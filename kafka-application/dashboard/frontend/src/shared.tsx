import React,{useState as state,useEffect as effect} from "react"
export const fmt = (v: any) =>
  v && typeof v === "object"
    ? JSON.stringify(v)
    : v == null
      ? "—"
      : typeof v === "number"
        ? v.toLocaleString("vi-VN")
        : String(v);
export const when = (t: any) =>
  t
    ? new Date(t).toLocaleString("vi-VN", { timeZone: "Asia/Ho_Chi_Minh" })
    : "—";
export const arr = (d: any) => (Array.isArray(d) ? d : []);
export const enc = encodeURIComponent;
export async function api(path: string, method = "GET", body?: any) {
  const form = body instanceof FormData;
  const r = await fetch("/api/v1/" + path, {
    method,
    headers: body && !form ? { "Content-Type": "application/json" } : {},
    body: form ? body : JSON.stringify(body),
  });
  const d = await r.json().catch(() => null);
  if (!r.ok)
    throw Error(
      r.status +
        " · " +
        (typeof d?.detail === "string"
          ? d.detail
          : JSON.stringify(d?.detail || r.statusText)),
    );
  return d;
}
export const post = (p: string, d?: any) => api(p, "POST", d);
export function useData(path: string, ms = 0) {
  const [d, set] = state<any>(null),
    [e, err] = state(""),
    [n, inc] = state(0);
  effect(() => {
    set(null);
    err("");
  }, [path]);
  effect(() => {
    let off = false,
      t: any;
    async function read() {
      try {
        const v = await api(path);
        if (!off) {
          set(v);
          err("");
        }
      } catch (x) {
        if (!off) err(String(x));
      } finally {
        if (!off && ms) t = setTimeout(read, ms);
      }
    }
    if (path) read();
    return () => {
      off = true;
      clearTimeout(t);
    };
  }, [path, n, ms]);
  return { d, e, reload: () => inc((x) => x + 1) };
}
export function live(path: string) {
  const [d, set] = state<any>(null);
  effect(() => {
    set(null);
    if (!path) return;
    let off = false,
      w: WebSocket,
      t: any;
    function connect() {
      w = new WebSocket(
        (location.protocol === "https:" ? "wss://" : "ws://") +
          location.host +
          "/ws/" +
          path,
      );
      w.onmessage = (m) => {
        if (!off) set(JSON.parse(m.data).data ?? null);
      };
      w.onclose = () => {
        if (!off) {
          set(null);
          t = setTimeout(connect, 4000);
        }
      };
    }
    connect();
    return () => {
      off = true;
      clearTimeout(t);
      w.close();
    };
  }, [path]);
  return d;
}
export function job() {
  const [busy, set] = state(false),
    [error, err] = state("");
  return {
    busy,
    error,
    run: async (fn: () => Promise<any>) => {
      if (busy) return;
      set(true);
      err("");
      try {
        await fn();
      } catch (x) {
        err(String(x));
      } finally {
        set(false);
      }
    },
  };
}
export function Alert({ v }: { v: any }) {
  return v ? <p className="alert">{String(v)}</p> : null;
}
export function Badge({ v }: { v: any }) {
  return (
    <span
      className={
        "tag " +
        (/^(live|online|pass|ok|stable|running|active|success|completed|done|ready|synced|assigned|consistent|đã bắt kịp|true)$/i.test(
          v,
        )
          ? "good"
          : /offline|disconnected|critical|fail|error|failed|faulty|stock_mismatch|failure|rejected|false/i.test(v)
            ? "bad"
            : /^(degraded|stale|draining|đang đọc)$/i.test(v)?"warn":v==="FROZEN"?"lead":"")
      }
    >
      {fmt(v)}
    </span>
  );
}
export function Raw({ d }: { d: any }) {
  return d != null ? (
    <details>
      <summary>Dữ liệu API</summary>
      <pre>{JSON.stringify(d, null, 2)}</pre>
    </details>
  ) : null;
}
export function Grid({ rows }: { rows: any[][] }) {
  return (
    <div className="stats">
      {rows.map(([l, v, Icon]) => (
        <section key={l}>
          <div className="tile">
            <Icon size={21} />
          </div>
          <div>
            <small>{l}</small>
            <strong>{fmt(v)}</strong>
          </div>
        </section>
      ))}
    </div>
  );
}
export function Table({ cols, rows }: { cols: string[]; rows: any[][] }) {
  return (
    <div className="scroll">
      <table>
        <thead>
          <tr>
            {cols.map((c) => (
              <th key={c}>{c}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((r, i) => (
            <tr key={i}>
              {r.map((v, j) => (
                <td key={j}>{React.isValidElement(v) ? v : fmt(v)}</td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
      {!rows.length && <p className="empty">Chưa có dữ liệu</p>}
    </div>
  );
}
