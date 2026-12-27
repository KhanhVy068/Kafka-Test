import { createContext, useContext, useEffect, useLayoutEffect, useRef, useState, type ReactNode } from "react";
import { api, Badge, enc, Table, fmt, when } from "./shared";

export type Position = {
  topic: string;
  partition: number;
  committed_offset: number | null;
  log_start_offset: number | null;
  log_end_offset: number | null;
  consumer_lag: number | null;
  consumer_id: string | null;
  consumer_host: string | null;
  partition_assignment: boolean | null;
};

type Group = {
  state: string;
  partitions: Position[];
  topic_lag: Record<string, number | null>;
  committed_topic_lag: Record<string, number | null>;
  total_lag: number | null;
};

type Sample = {
  snapshot_id: number;
  sampled_at: string;
  cluster_id: string | null;
  group_offsets: Record<string, Group>;
  group_ids: Record<string, string>;
  names: Record<string, string>;
  sample_interval_seconds: number;
  partitions: { topic: string; partition: number }[];
  [key: string]: any;
};

type Feed = {
  snapshot: Sample | null;
  connected: boolean;
  stale_after_seconds: number;
  kafbat_url: string;
  kafbat_cluster: string;
};

type Phase = "LIVE" | "FROZEN" | "STALE" | "DISCONNECTED";
const HISTORY_LIMIT = 180;

function useMonitorFeed() {
  const [feed, setFeed] = useState<Feed | null>(null);
  const [history, setHistory] = useState<Sample[]>([]);
  const [transport, setTransport] = useState<"WebSocket" | "REST" | null>(null);
  const [request, setRequest] = useState(0);
  const [now, setNow] = useState(Date.now);

  useEffect(() => {
    const timer = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(timer);
  }, []);

  useEffect(() => {
    let stopped = false;
    let websocket: WebSocket | undefined;
    let reconnect: ReturnType<typeof setTimeout>;
    let timeout: ReturnType<typeof setTimeout>;
    let received = false;
    let inFlight = false;
    let receivedWS = 0;
    const abort = new AbortController();

    function accept(value: Feed, source: "WebSocket" | "REST") {
      if (stopped) return;
      setFeed((old) => {
        if (old?.snapshot && (!value.snapshot || value.snapshot.snapshot_id < old.snapshot.snapshot_id)) {
          return value.snapshot ? old : { ...value, snapshot: old.snapshot };
        }
        return value;
      });
      const sample = value.snapshot;
      if (sample) setHistory((old) => {
        const last = old.at(-1);
        if (last && last.snapshot_id >= sample.snapshot_id) return old;
        return [...(last?.cluster_id === sample.cluster_id ? old : []), sample].slice(-HISTORY_LIMIT);
      });
      setTransport(source);
    }

    async function read(force = false) {
      if ((!force && received) || inFlight) return;
      inFlight = true;
      const generation = receivedWS;
      const controller = new AbortController();
      const abortRead = () => controller.abort();
      abort.signal.addEventListener("abort", abortRead, { once: true });
      const deadline = setTimeout(abortRead, 3000);
      try {
        const response = await fetch("/api/v1/monitor", { signal: controller.signal, cache: "no-store" });
        if (!response.ok) throw new Error(String(response.status));
        const value = await response.json() as Feed;
        if (generation === receivedWS) accept(value, received ? "WebSocket" : "REST");
      } catch {
        if (!stopped && !received) setTransport(null);
      } finally {
        clearTimeout(deadline);
        abort.signal.removeEventListener("abort", abortRead);
        inFlight = false;
      }
    }

    function connect() {
      websocket = new WebSocket((location.protocol === "https:" ? "wss://" : "ws://") + location.host + "/ws/monitor");
      timeout = setTimeout(() => websocket?.close(), 5000);
      websocket.onmessage = (message) => {
        try {
          const value = JSON.parse(message.data).data as Feed;
          if (!value) return;
          received = true;
          receivedWS++;
          clearTimeout(timeout);
          timeout = setTimeout(() => websocket?.close(), 5000);
          accept(value, "WebSocket");
        } catch {
          websocket?.close();
        }
      };
      websocket.onclose = () => {
        if (stopped) return;
        clearTimeout(timeout);
        received = false;
        void read();
        reconnect = setTimeout(connect, 2000);
      };
    }

    connect();
    void read(true);
    const fallback = setInterval(() => void read(), 1000);
    return () => {
      stopped = true;
      abort.abort();
      websocket?.close();
      clearTimeout(reconnect);
      clearTimeout(timeout);
      clearInterval(fallback);
    };
  }, [request]);

  return { feed, history, transport, now, refresh: () => setRequest((n) => n + 1) };
}

function useMonitorState() {
  const source = useMonitorFeed();
  const [demo, setDemo] = useState(false);
  const [effects, setEffects] = useState(true);
  const [compare, setCompare] = useState(false);
  const [held, setHeld] = useState<Sample | null>(null);
  const [scope, setScope] = useState({ topic: "", group: "" });
  const sample = held ?? source.feed?.snapshot ?? null;
  const age = sample ? Math.max(0, (source.now - Date.parse(sample.sampled_at)) / 1000) : null;
  const phase: Phase = held ? "FROZEN" : !source.transport || age == null ? "DISCONNECTED"
    : age > (source.feed?.stale_after_seconds ?? 5) ? "STALE"
    : source.feed?.connected ? "LIVE" : "DISCONNECTED";
  const history = held ? source.history.filter((row) => row.snapshot_id <= held.snapshot_id && row.cluster_id === held.cluster_id) : source.history;
  return { ...source, visibleHistory: history, phase, age, sample, demo, setDemo, effects, setEffects,
    compare, setCompare, held, setHeld, scope, setScope };
}

const Context = createContext<ReturnType<typeof useMonitorState> | null>(null);
export function MonitorProvider({ children }: { children: ReactNode }) {
  const monitor = useMonitorState();
  return <Context.Provider value={monitor}>{children}</Context.Provider>;
}

export function useMonitor() {
  return useContext(Context)!;
}

export function useFrozenValue<T>(value: T, key: string) {
  const { held } = useMonitor();
  const saved = useRef({ key, value });
  useLayoutEffect(() => {
    if (!held || saved.current.key !== key) saved.current = { key, value };
  }, [held, key, value]);
  return held && saved.current.key === key ? saved.current.value : value;
}

export function MonitorControls({ page }: { page: number }) {
  const m = useMonitor();
  const [error, setError] = useState("");
  const groups = Object.keys(m.sample?.group_offsets ?? {});
  const topics = [...new Set(m.sample?.partitions.map((p) => p.topic))].sort();
  const group = m.scope.group;
  const topic = m.scope.topic;
  const linkedGroup = group || (page === 2 ? m.sample?.group_ids.inventory : undefined);
  const linkedTopic = topic || m.sample?.names[({1: "consistency", 3: "orders", 4: "updated", 5: "payments"} as Record<number, string>)[page]];
  let href: string | undefined;
  try {
    const url = new URL(m.feed?.kafbat_url ?? "");
    if (["http:", "https:"].includes(url.protocol)) {
      const cluster = m.feed?.kafbat_cluster;
      if (cluster && (linkedGroup || linkedTopic)) {
        const base = url.pathname.endsWith("/") ? url.pathname.slice(0, -1) : url.pathname;
        url.pathname = base + "/ui/clusters/" + enc(cluster)
          + (linkedGroup ? "/consumer-groups/" + enc(linkedGroup) : "/topics/" + enc(linkedTopic!));
      }
      href = url.toString();
    }
  } catch { /* The link is disabled until a valid base URL is available. */ }

  return <section className="monitor-controls">
    <div className="row">
      <Badge v={m.phase} /> <small>Mẫu {when(m.sample?.sampled_at)} · Tuổi {m.age?.toFixed(1) ?? "—"}{m.age != null && " s"} · {m.transport ?? "—"}</small>
      <small className="monitor-cluster" title={m.sample?.cluster_id ?? undefined}>Cluster ID {m.sample?.cluster_id ?? "—"}</small>
      <button type="button" aria-pressed={m.demo} onClick={() => {
        m.setDemo(!m.demo);
        if (m.demo) m.setHeld(null);
      }}>Demo Mode</button>
      {href && <a className="download" href={href} target="_blank" rel="noreferrer">Mở Kafbat UI</a>}
    </div>
    {m.demo && <div className="row monitor-options">
      <button type="button" disabled={!m.sample} onClick={() => m.setHeld(m.held ? null : m.sample)}>{m.held ? "Resume" : "Freeze"}</button>
      <button type="button" onClick={m.refresh}>Refresh</button>
      <button type="button" onClick={() => {
        setError("");
        const operation = document.fullscreenElement ? document.exitFullscreen() : document.documentElement.requestFullscreen();
        void operation.catch(() => setError("Trình duyệt chưa cho phép toàn màn hình."));
      }}>Toàn màn hình</button>
      <select aria-label="Topic theo dõi" value={topic} onChange={(e) => m.setScope({ group, topic: e.target.value })}>
        <option value="">Topic của trang</option>{topics.map((name) => <option key={name}>{name}</option>)}
      </select>
      <select aria-label="Consumer Group theo dõi" value={group} onChange={(e) => m.setScope({ topic, group: e.target.value })}>
        <option value="">Group của trang</option>{groups.map((name) => <option key={name}>{name}</option>)}
      </select>
      <label><input type="checkbox" checked={m.compare} onChange={(e) => m.setCompare(e.target.checked)} /> Đối chiếu Kafbat</label>
      <label><input type="checkbox" checked={m.effects} onChange={(e) => m.setEffects(e.target.checked)} /> Hiệu ứng</label>
      <select aria-label="Lịch sử snapshot" value={m.held?.snapshot_id ?? ""} onChange={(e) => {
        m.setHeld(m.history.find((sample) => sample.snapshot_id === Number(e.target.value)) ?? null);
      }}>
        <option value="">Mẫu mới nhất</option>
        {m.held && !m.history.some((s) => s.snapshot_id === m.held?.snapshot_id) && <option value={m.held.snapshot_id}>{when(m.held.sampled_at)}</option>}
        {[...m.history].reverse().map((s) => <option key={s.snapshot_id} value={s.snapshot_id}>{when(s.sampled_at)}</option>)}
      </select>
      {error && <small role="status">{error}</small>}
    </div>}
  </section>;
}

export function OffsetProgress({ row }: { row: Position }) {
  const { log_start_offset: low, log_end_offset: high, committed_offset: current, consumer_lag: lag } = row;
  if (low == null || high == null || current == null || lag == null) return <>—</>;
  const total = high - low;
  const progress = total === 0 ? 100 : (current - low) / total * 100;
  return <div className="offset-progress"><progress aria-label={"Tiến độ partition " + row.partition} value={progress} max={100} /><small>{progress.toFixed(1)}%</small></div>;
}

export function OffsetTable({ title, group, topic, sale }: { title: string; group?: string; topic?: string; sale?: any }) {
  const m = useMonitor();
  const data = group ? m.sample?.group_offsets[group] : undefined;
  const rows = (data?.partitions ?? []).filter((row) => !topic || row.topic === topic);
  const compare = m.demo && m.compare;
  const orders = m.sample?.names.orders;
  const previous = group ? m.visibleHistory.at(-2)?.group_offsets[group] : undefined;
  const totalLag = topic ? (compare ? data?.committed_topic_lag?.[topic] : data?.topic_lag[topic]) : data?.total_lag;
  return <section className="monitor-panel">
    <header><h2>{title}</h2><Badge v={data?.state ?? "UNKNOWN"} /></header>
    <div className="flow"><b>{group ?? "—"}</b><span>{topic ?? "Mọi topic của group"}</span>
      <span>{topic ? compare ? "Lag topic · có commit" : "Lag topic" : "Total Lag group · có commit"} <b>{fmt(totalLag)}</b></span></div>
    <Table cols={[...(!topic ? ["Topic"] : []), ...(compare
      ? ["Partition", "Consumer ID", "Host", "Consumer Lag", "Current Offset", "End Offset"]
      : ["Partition", "Leader", "ISR", "Current Offset", "End Offset", "Consumer Lag", "Consumer ID", "Tiến độ", ...(sale ? ["ACK phiên", "Tỷ lệ ACK"] : [])]) ]}
      rows={rows.map((row) => {
        const partition = m.sample?.rows?.[row.topic + ":" + row.partition];
        const prior = previous?.partitions.find((p) => p.topic === row.topic && p.partition === row.partition);
        const owner = <span className="owner" title={row.consumer_id ?? undefined}>{row.consumer_id ?? "—"}</span>;
        const ack = sale?.sent != null && row.topic === orders
          ? (sale.ack_by_partition ? sale.ack_by_partition[row.partition] ?? 0 : sale.partitions?.find((p) => p.partition === row.partition)?.sent) : null;
        const change = row.consumer_lag != null && prior?.consumer_lag != null ? row.consumer_lag - prior.consumer_lag : 0;
        const offset = (v: number | null, old: number | null | undefined) =>
          v != null && old != null && v > old && m.demo && m.effects
            ? <span key={v} className="offset-changed" title={"Đã tăng " + fmt(v - old)}>{fmt(v)} ↑</span> : fmt(v);
        return [...(!topic ? [row.topic] : []), ...(compare
          ? [row.partition, owner, row.consumer_host, row.consumer_lag, row.committed_offset, row.log_end_offset]
          : ["P" + row.partition, partition?.leader == null ? null : <span className="tag lead">B{partition.leader}</span>,
            partition ? partition.isr.length + "/" + partition.rf : null,
            offset(row.committed_offset, prior?.committed_offset), offset(row.log_end_offset, prior?.log_end_offset),
            change > 0 ? <span className="tag warn">{fmt(row.consumer_lag)} · tăng {fmt(change)}</span> :
              change < 0 ? <span className="tag good">{fmt(row.consumer_lag)} · giảm {fmt(-change)}</span> : row.consumer_lag,
            owner, <OffsetProgress row={row} />,
            ...(sale ? [ack, ack != null && sale.sent > 0 ? (100 * ack / sale.sent).toFixed(1) + "%" : null] : [])])];
      })} />
  </section>;
}

export function watchReplay(sessionId: string) {
  return api("monitor/replay/" + enc(sessionId), "POST");
}
