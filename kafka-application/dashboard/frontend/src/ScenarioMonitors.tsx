import { useEffect, useState } from "react";
import { useFrozenValue, useMonitor, OffsetProgress, watchReplay } from "./LiveMonitor";
import { Metrics, Plot } from "./Cluster";
import { Alert, Badge, Table, arr, fmt, live, useData } from "./shared";

export function ReplayMonitor({ session, sessionId, topic }: { session: any; sessionId: string; topic?: string }) {
  const m = useMonitor();
  const [error, setError] = useState("");
  const group = session?.session_id === sessionId ? session?.group_id : undefined;
  useEffect(() => {
    setError("");
    if (!group || !/^[a-f0-9]{32}$/.test(sessionId)) return;
    let cancelled = false;
    watchReplay(sessionId).catch((reason) => { if (!cancelled) setError(String(reason)); });
    return () => { cancelled = true; };
  }, [group, sessionId]);
  const positions = (m.sample?.group_offsets[group]?.partitions ?? []).filter((row) => row.topic === topic);
  const affected = arr(session?.items).filter((item) => item.kafka);
  return <section className="monitor-panel">
    <header><h2>Kafka Log · {topic ?? "—"}</h2><Badge v={session?.phase ?? "—"} /></header>
    <small>Consumer Group {group ?? "—"} · Mỗi partition có con trỏ commit riêng.</small>
    <Alert v={error} />
    {affected.map((item) => {
      const event = item.kafka;
      const row = positions.find((position) => position.partition === event.partition);
      const next = row?.committed_offset;
      // Retain only positions whose bounds were observed. The event is preserved in the session record.
      const offsets = [...new Set([event.offset - 1, event.offset, event.offset + 1, next]
        .filter((offset) => offset === event.offset || offset != null && row?.log_start_offset != null &&
          row.log_end_offset != null && offset >= row.log_start_offset &&
          (offset < row.log_end_offset || offset === next && offset === row.log_end_offset)))].sort((a, b) => a - b);
      return <div key={event.event_id} className="replay-partition">
        <b>P{event.partition} · {item.product_id}</b>
        <div className="flow" aria-label={"Vị trí offset partition " + event.partition}>
          {offsets.map((offset) => <span key={offset} className={"tag " + (offset === event.offset
            ? session.phase === "REPLAYED" ? "good" : "warn" : "follow")}>
            Offset {fmt(offset)}{offset === event.offset ? session.phase === "REPLAYED" ? " · Đã đọc lại"
              : session.phase === "NORMAL_DONE" ? " · Sự kiện đã đọc" : " · Sự kiện cần replay" : ""}
            {offset === next ? " · Đọc tiếp" : ""}</span>)}
        </div>
        <Metrics items={[["Current Offset",next],["End Offset",row?.log_end_offset],["Consumer Lag",row?.consumer_lag],
          ["Vị trí đọc tiếp theo",next],["Offset sự kiện",event.offset],["Stock View trước đơn",item.snapshot?.stock],
          ["Stock View lỗi",item.fault_stock_view?.stock],["Stock View hiện tại",item.stock_view?.stock],["Inventory hiện tại",item.source?.stock]]} />
        <small className="break-token">Event ID {event.event_id} · Commit xác nhận ở bước gần nhất {fmt(session.kafka_commits?.[event.partition])}</small>
      </div>;
    })}
    {!affected.length && <p>Chưa có sự kiện của phiên.</p>}
  </section>;
}

export function DistributionMonitor({ topic }: { topic?: string }) {
  const m = useMonitor();
  const ws = live("services");
  const rest = useData(ws?.length ? "" : "services", 5000);
  const services = useFrozenValue(ws?.length ? ws : rest.d, "distribution-services");
  const groupIds = m.sample?.group_ids;
  const notification = arr(services).find((s) => s.name === "notification-1");
  const state = notification?.state === "running" ? "ONLINE" : ["exited", "dead"].includes(notification?.state) ? "OFFLINE"
    : notification?.state ? notification.state.toUpperCase() : "UNKNOWN";
  const roles = [[groupIds?.inventory, "Inventory"], [groupIds?.notification, "Notification"]] as const;
  const observed = roles.map(([id, label]) => {
    const group = id ? m.sample?.group_offsets[id] : undefined;
    const lag = topic ? group?.topic_lag[topic] : null;
    return {id, label, group, lag};
  });
  const scopedTopic = (m.demo && m.scope.topic) || topic;
  const filtered = observed.filter(({ id }) => !m.demo || !m.scope.group || m.scope.group === id);
  const chart = m.visibleHistory.map((sample) => ({
    elapsed_seconds: (Date.parse(sample.sampled_at) - Date.parse(m.visibleHistory[0].sampled_at)) / 1000,
    inventory: topic ? sample.group_offsets[groupIds?.inventory ?? ""]?.topic_lag[topic] : null,
    notification: topic ? sample.group_offsets[groupIds?.notification ?? ""]?.topic_lag[topic] : null,
  }));
  const plot = <Plot data={chart} title={"Consumer Lag · " + (topic ?? "topic thanh toán")}
    keys={{inventory:"Inventory",notification:"Notification"}} />;
  return <>
    <section className="monitor-panel">
      <h2>Payment Service → {topic ?? "—"}</h2>
      <div className="distribution-branches">{observed.map(({ id, label, group, lag }) => {
        const status = label === "Notification" && state !== "ONLINE" ? state
          : group?.state === "STABLE" && lag === 0 ? "Đã bắt kịp" : group?.state === "STABLE" && lag != null ? "Đang đọc" : group?.state ?? "UNKNOWN";
        return <div key={label} className="flow"><span aria-hidden="true">↳</span><b>{label}</b><span>{id ?? "—"}</span>
          <Badge v={status} /><span>Lag topic {fmt(lag)}</span></div>;
      })}</div>
      <Table cols={["Consumer Group","Partition","Current Offset","End Offset","Lag","Consumer ID","Trạng thái","Tiến độ"]}
        rows={filtered.flatMap(({ id, group }) => (group?.partitions ?? []).filter((row) => row.topic === scopedTopic)
          .map((row) => [id,"P"+row.partition,row.committed_offset,row.log_end_offset,row.consumer_lag,
            <span className="owner" title={row.consumer_id ?? undefined}>{row.consumer_id ?? "—"}</span>,
            <Badge v={id === groupIds?.notification && state === "OFFLINE" ? state : row.partition_assignment == null
              ? "UNKNOWN" : row.partition_assignment ? "ASSIGNED" : "UNASSIGNED"}/>, <OffsetProgress row={row} />]))} />
      {scopedTopic !== topic && <small>Phạm vi bảng {scopedTopic}. Biểu đồ giữ topic thanh toán để so sánh hai nhánh.</small>}
    </section>
    {m.demo ? <details><summary>Biểu đồ Lag của hai group</summary>{plot}</details> : plot}
  </>;
}
