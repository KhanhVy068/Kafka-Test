import React, { useEffect, useState } from "react"
import { CheckCircle2, AlertTriangle } from "lucide-react"
import { Alert, Badge, Table, when, fmt, live, useData, post, arr } from "./shared"
import { useFrozenValue, useMonitor } from "./LiveMonitor"

// These exports are also used by the overview page.
function Tag({v}:any){
 const style=["RUNNING","ONLINE","CONSISTENT","PASS"].includes(v)?"good":["FAILED","ERROR","INCONSISTENT","FAIL","STOPPED","NOT_RUNNING","CRITICAL","OFFLINE"].includes(v)?"bad":
 ["DEGRADED","PAUSED","REBALANCING","PENDING"].includes(v)?"warn":v==="RESOLVED"?"follow":""
 return <span className={"tag "+style}>{v||"UNKNOWN"}</span>
}
export function Pipeline({d}:any){
 const t=d?.streams
 return <section>
  <header><h2>CDC và Kafka Streams</h2><small>{when(d?.observed)}</small></header>
  {!d?<p>Đang kết nối WebSocket…</p>:d.enabled===false?<p>Môi trường này chưa bật Kafka Streams.</p>:
  <><div className="pipeline">
    {[[ "Kafka Cluster",d.cluster],["Kafka Connect",d.connect],["Inventory Connector",d.source?.state,d.source?.task],
     ["Stock View Connector",d.target?.state,d.target?.task],["CDC Adapter",d.adapter],["Stock View Consumer",d.consumer],
     ["Kafka Streams",t?.state]].map(([name,v,task])=><div key={name}><small>{name}</small><Tag v={v}/>{task&&<small>Task 0 · {task}</small>}</div>)}
  </div>
  <small>{t?.application_id} · {t?.guarantee} · {t?.ready?"Streams sẵn sàng":"Chưa xác nhận sẵn sàng"}</small>
  <div className="row">{[...new Set<string>(arr(d.output).map(p=>p.topic))].map(topic=><span key={topic}>{topic} {arr(d.output).filter(x=>x.topic===topic).map(p=><span key={p.partition}> P{p.partition} <Tag v={p.status}/></span>)}</span>)}</div>
  {!d.caught_up&&d.observed&&<small>Đang nạp lịch sử output từ Kafka…</small>}
  {!d.fresh&&<Alert v="Chưa đủ dữ liệu mới để xác nhận trạng thái. Các kết quả đã lưu chỉ phản ánh lần quan sát trước."/>}</>}
 </section>
}
export function OverviewPipeline(){
 const q=useData("uc01/pipeline",4000)
 const data=useFrozenValue(q.d,"overview-uc01")
 return <><Alert v={q.e}/><Pipeline d={data}/></>
}

type Verdict = "Đồng bộ" | "Sai lệch" | null
type Entry = { at: string | number, source: string, message: string, key: string }

function stockOf(row: any): number | null {
  const n = row?.stock ?? row?.stock_after
  return Number.isFinite(n) ? n : null
}

function verdict(d: any, id: string): Verdict {
  if (!d.fresh || d.enabled === false || d.caught_up === false || d.streams?.ready === false) return null
  const v = d.consistency?.[id]
  if (!v || !["CONSISTENT", "RESOLVED", "INCONSISTENT"].includes(v.status)) return null
  const a = d.inventory?.[id], b = d.stock_view?.[id]
  const x = stockOf(a), y = stockOf(b)
  // A stale output for the previous version must not label a newer DB snapshot.
  if (x !== (v.inventory_stock ?? null) || y !== (v.stock_view_stock ?? null)) return null
  if (v.inventory_version != null && a?.version !== v.inventory_version) return null
  if (v.stock_view_version != null && b?.version !== v.stock_view_version) return null
  if (v.status === "INCONSISTENT") return "Sai lệch"
  return x != null && x === y && a?.version != null && a.version === b?.version ? "Đồng bộ" : null
}

function value(n: number | null) {
  return n == null ? "—" : fmt(n)
}

function eventRows(d: any, id: string): Entry[] {
  const events = new Map<string, Entry>()
  function add(e: Entry) {
    if (e.at != null && !events.has(e.key)) events.set(e.key, e)
  }
  for (const r of arr(d.cdc)) {
    const e = r.value?.payload ?? r.value
    if ((r.product_id ?? e?.after?.product_id ?? e?.before?.product_id) !== id) continue
    const db = r.kind === "stock_view" || (r.topic && r.topic === d.names?.stock_view)
      ? "Stock View" : r.kind === "inventory" || (r.topic && r.topic === d.names?.inventory)
      ? "Inventory" : r.kind || "Database"
    const before = stockOf(e?.before), after = stockOf(e?.after)
    const message = e?.op === "d" ? db + " đã xóa sản phẩm"
      : e == null ? db + " · Tombstone"
      : e.op === "r" ? db + " · Tồn kho ban đầu " + value(after)
      : e.op === "c" ? db + " · Tạo sản phẩm với tồn kho " + value(after)
      : before == null ? db + " · Tồn kho cập nhật " + value(after)
      : db + " · " + value(before) + " → " + value(after)
    add({at:r.at, source:"CDC", message, key:JSON.stringify(["cdc",r.topic,r.kind,r.partition,r.offset ?? r.at])})
  }
  for (const r of arr(d.recent)) {
    const v = r.value
    if (!v || (v.product_id ?? r.product_id) !== id || v.status !== "CONSISTENT") continue
    const at = v.updated_at ?? r.at
    add({at,source:"Kafka Streams",message:"Đồng bộ · Tồn kho " + value(v.inventory_stock),
      key:JSON.stringify(["sync",id,v.inventory_version ?? at])})
  }
  for (const r of arr(d.alerts)) {
    const v = r.value ?? r
    if ((v.product_id ?? r.product_id) !== id) continue
    const resolved = v.status === "RESOLVED" || v.event_type === "InventoryDiscrepancyResolved"
    if (!resolved && v.status !== "INCONSISTENT" && v.event_type !== "InventoryDiscrepancyDetected") continue
    const at = v.timestamp ?? r.at ?? v.resolved_at ?? v.detected_at
    const extra = v.absolute_difference > 0 ? " · Chênh lệch " + fmt(v.absolute_difference) + " sản phẩm" : ""
    add({at,source:"Kafka Streams",message:resolved ? "Đã đồng bộ trở lại" : "Phát hiện sai lệch" + extra,
      key:JSON.stringify(["streams",v.event_id ?? v.alert_id ?? at,resolved])})
  }
  return [...events.values()].sort((a,b)=>new Date(b.at).getTime()-new Date(a.at).getTime()).slice(0,20)
}

// Use the Overview inventory API. The UC01 scenario endpoints require a run ID
// and enforce a fixed sequence that does not fit free product selection.
async function updateInventory(id: string, version: number, stock: number) {
  const response = await fetch("/api/v1/products/" + encodeURIComponent(id) + "/stock", {
    method:"PUT", headers:{"Content-Type":"application/json"},
    body:JSON.stringify({expected_version:version,stock})
  })
  if (!response.ok) {
    const body = await response.json().catch(()=>null)
    throw new Error(response.status === 409 ? "Tồn kho đã thay đổi. Kiểm tra lại số lượng rồi thử lại."
      : typeof body?.detail === "string" ? body.detail : "Không cập nhật được Inventory (HTTP " + response.status + ").")
  }
}

export function Consistency() {
  const m = useMonitor()
  const ws = live("uc01")
  const rest = useData(ws ? "" : "uc01/status", 1500)
  const feed = useFrozenValue(ws || rest.d,"uc01")
  const d: any = feed || {}
  const [selected, select] = useState("")
  const [input, setInput] = useState("")
  const [busy, setBusy] = useState<""|"stock"|"switch">("")
  const [error, setError] = useState("")
  const [waiting, setWaiting] = useState<"RUNNING"|"STOPPED"|null>(null)
  const [pending, setPending] = useState<{id:string,version:number}|null>(null)
  const [stale, setStale] = useState(false)
  const consumer = String(d.consumer ?? "").toUpperCase()
  const on = consumer === "RUNNING"
  const off = consumer === "STOPPED" || consumer === "EXITED"
  const enabled = !!feed && d.enabled !== false
  const locked = !!d.run?.running
  const ids = Array.from(new Set<string>([
    ...Object.keys(d.inventory || {}), ...Object.keys(d.stock_view || {}), ...Object.keys(d.consistency || {})
  ])).sort((a,b)=>a.localeCompare(b,"vi",{numeric:true}))
  const options = ids.filter(x=>d.inventory?.[x] && d.inventory[x].is_active !== false)
  const pid = options.includes(selected) ? selected : options[0] || ""
  const current = d.inventory?.[pid]
  const title = (id:string) => d.inventory?.[id]?.product_name || d.stock_view?.[id]?.product_name || id
  const x = stockOf(current), y = stockOf(d.stock_view?.[pid])
  const n = Number(input)
  const valid = /^\d+$/.test(input) && Number.isSafeInteger(n) && n >= 0 && n <= 2147483647
  const blocked = !enabled || locked || stale || !!busy || !!waiting || !!pending || !!m.held
  const canSave = !blocked && valid && !!current && current.is_active !== false &&
    Number.isSafeInteger(current.version) && x !== n
  const statusFor = (id:string) => stale && !m.held || pending?.id === id ? null : verdict(d,id)
  const status = statusFor(pid)
  const [serviceEvents, setServiceEvents] = useState<Entry[]>([])
  const lastState = React.useRef("")
  useEffect(()=>{
    if (!on && !off) return
    const next = on ? "RUNNING" : "STOPPED"
    if (lastState.current && lastState.current !== next && d.observed) {
      const at = d.observed
      const message = on ? "Stock View Consumer đã hoạt động trở lại" : "Stock View Consumer đã dừng"
      setServiceEvents(prev=>[{at,source:"Hệ thống",message,key:"service-"+at+"-"+next},...prev].slice(0,20))
    }
    lastState.current = next
  }, [on,off,d.observed])
  const rows = [...eventRows(d,pid),...serviceEvents]
    .sort((a,b)=>new Date(b.at).getTime()-new Date(a.at).getTime()).slice(0,20)
  const kafkaEvents = [...arr(d.cdc),...arr(d.recent),...arr(d.alerts)]
    .filter(r=>r.product_id===pid).sort((a,b)=>Date.parse(b.at)-Date.parse(a.at)).slice(0,25)
  const alert = arr(d.alerts).filter(r=>r.product_id===pid && r.value?.status==="INCONSISTENT").at(-1)
  const names = m.sample?.names

  useEffect(()=>{
    if (pid && selected !== pid) { select(pid); setInput("") }
  },[pid,selected])
  useEffect(()=>{
    if (!feed || m.held) return
    setStale(false)
    const timer = window.setTimeout(()=>setStale(true),30000)
    return ()=>window.clearTimeout(timer)
  },[feed,m.held])
  useEffect(()=>{
    if (!waiting) return
    if ((waiting==="RUNNING" && on) || (waiting==="STOPPED" && off)) {
      setWaiting(null)
      return
    }
    const timer=window.setTimeout(()=>{
      setWaiting(null)
      setError("Chưa xác nhận được trạng thái Consumer. Kiểm tra trang Tổng quan.")
    },30000)
    return ()=>window.clearTimeout(timer)
  },[waiting,on,off])
  const seenVersion = pending ? d.inventory?.[pending.id]?.version : undefined
  useEffect(()=>{
    if (!pending) return
    if (seenVersion > pending.version) {
      setPending(null)
      return
    }
    const timer=window.setTimeout(()=>{
      setPending(null)
      setError("Chưa thấy phiên bản Inventory mới. Kiểm tra kết nối trước khi gửi lại.")
    },15000)
    return ()=>window.clearTimeout(timer)
  },[pending,seenVersion])

  async function save(e:React.FormEvent) {
    e.preventDefault()
    if (!canSave) return
    setError("")
    setBusy("stock")
    try {
      await updateInventory(pid,current.version,n)
      setPending({id:pid,version:current.version})
      setInput("")
    } catch (e) { setError(String(e)) }
    finally { setBusy("") }
  }
  async function toggle() {
    if (blocked || (!on && !off)) return
    setBusy("switch")
    setError("")
    try {
      await post("services/stock-view-1/" + (on ? "stop" : "start"))
      setWaiting(on ? "STOPPED" : "RUNNING")
    } catch (e) { setError(String(e)) }
    finally { setBusy("") }
  }

  if (!feed) return <section><p>Đang kết nối UC01…</p></section>
  if (!enabled) return <section><p>Môi trường này chưa bật Kafka Streams.</p></section>
  return <div className="uc01-manual">
    <style>{styles}</style>
    <div className="uc01-controls">
      <section>
        <form onSubmit={save}>
          <label>Chọn sản phẩm
            <select value={pid} disabled={!options.length || !!busy || !!pending}
              onChange={e=>{select(e.target.value);setInput("");setError("")}}>
              {!options.includes(pid) && <option value={pid}>{pid || "Chưa có sản phẩm"}</option>}
              {options.map(id=><option key={id} value={id}>{id}{title(id)!==id ? " · "+title(id) : ""}</option>)}
            </select>
          </label>
          <label>Tồn kho mới
            <input type="number" min={0} max={2147483647} step={1} required placeholder="Nhập số lượng"
              value={input} disabled={blocked || !current} onChange={e=>setInput(e.target.value)}/>
          </label>
          <button type="submit" className="primary" disabled={!canSave}>
            {busy==="stock" || pending ? "Đang cập nhật…" : "Cập nhật Inventory"}
          </button>
        </form>
      </section>
      <section className="uc01-service">
        <div><b>Stock View Consumer</b>
          <small>{busy==="switch" || waiting ? "Đang chuyển trạng thái…" : stale ? "Mất kết nối"
            : on ? "Đang hoạt động" : off ? "Đã dừng" : "Chưa rõ trạng thái"}</small>
        </div>
        <button type="button" role="switch" aria-label="Stock View Consumer"
          aria-checked={on} disabled={blocked || (!on && !off)} onClick={toggle}
          title={on ? "Dừng Stock View Consumer" : "Khởi động Stock View Consumer"}>
          <span/>
        </button>
      </section>
    </div>
    <section className="monitor-panel">
      <header><h2>Luồng kiểm tra tồn kho</h2>
        <Badge v={status==="Đồng bộ"?"CONSISTENT":status==="Sai lệch"?"STOCK_MISMATCH":"—"}/></header>
      <div className="flow"><b>Inventory Database</b><span>→ Debezium CDC</span>
        <span>→ {names?.cdc_inventory ?? d.names?.inventory ?? "—"}</span><span>→ Kafka Streams</span>
        <span>← {names?.view ?? d.names?.stock_view ?? "—"} (Stock View)</span></div>
      <div className="flow"><b>{names?.updated ?? d.names?.updated ?? "—"}</b><span>→ Stock View</span>
        <span>· Kết quả {names?.consistency ?? "—"}</span><span>· Cảnh báo {names?.alerts ?? "—"}</span></div>
      <small>Ngưỡng cảnh báo {d.streams?.threshold_ms != null ? fmt(d.streams.threshold_ms/1000)+" s" : "—"}
        {" · Phát hiện sai lệch "}{when(alert?.value?.detected_at ?? alert?.value?.timestamp ?? alert?.at)}</small>
    </section>
    <Alert v={error || (locked ? "Có phiên UC01 đang chạy. Hãy kết thúc phiên đó trước khi thao tác."
      : stale ? "Mất cập nhật từ WebSocket. Hãy kiểm tra kết nối."
      : !d.fresh || d.streams?.ready===false ? "Chưa có dữ liệu mới từ Kafka Streams." : "")}/>
    {status && <div role="status" aria-live="polite" className={"uc01-banner "+(status==="Đồng bộ"?"sync":"diff")}>
      {status==="Đồng bộ" ? <CheckCircle2 size={22}/> : <AlertTriangle size={22}/>}
      <b>Kafka Streams · {status}</b>
      <span>{pid} · Inventory {value(x)} · Stock View {value(y)}
        {status==="Sai lệch" && (x==null || y==null ? " · Thiếu dữ liệu ở một nguồn"
          : x===y ? " · Kiểm tra phiên bản dữ liệu" : " · Chênh lệch "+fmt(Math.abs(x-y))+" sản phẩm")}
      </span>
    </div>}
    <section>
      <h2>So sánh tồn kho</h2>
      <div className="uc01-scroll">
        <table>
          <thead><tr>{["Mã SP","Tên sản phẩm","Inventory","Stock View","Chênh lệch","Trạng thái"].map(h=><th key={h}>{h}</th>)}</tr></thead>
          <tbody>
            {[...ids].sort((a,b)=>Number(b===pid)-Number(a===pid)).map(id=>{
              const a=d.inventory?.[id], b=d.stock_view?.[id]
              const left=stockOf(a), right=stockOf(b), state=statusFor(id)
              return <tr key={id} className={id===pid?"uc01-chosen":""}>
                <td>{id}</td><td>{title(id)===id ? "—" : title(id)}</td>
                <td title={"Version "+fmt(a?.version)}>{value(left)}</td>
                <td title={"Version "+fmt(b?.version)}>{value(right)}</td>
                <td>{left==null || right==null ? "—" : fmt(Math.abs(left-right))}</td>
                <td>{state ? <span className={"uc01-pill "+(state==="Đồng bộ"?"sync":"diff")}>{state}</span> : "—"}</td>
              </tr>
            })}
            {!ids.length && <tr><td colSpan={6}>Chưa có dữ liệu tồn kho.</td></tr>}
          </tbody>
        </table>
      </div>
    </section>
    <section>
      <h2>Nhật ký CDC và Kafka Streams {pid && <small>· {pid}</small>}</h2>
      <Table cols={["Topic","Partition","Offset","Tồn trước","Tồn sau","Trạng thái / sự kiện","Thời gian"]}
        rows={kafkaEvents.map(r=>{
          const event=r.value?.payload??r.value
          const change=r.kind==="updated"?event?.data:event
          return [r.topic,r.partition,r.offset,stockOf(change?.before)??change?.stock_before??null,
            stockOf(change?.after)??change?.stock_after??change?.inventory_stock??null,
            event?.status==="INCONSISTENT"?"STOCK_MISMATCH":event?.status??event?.event_type??event?.op,when(r.at)]
        })}/>
      <div className="uc01-scroll uc01-log">
        <table>
          <thead><tr><th>Thời gian</th><th>Nguồn</th><th>Nội dung</th></tr></thead>
          <tbody>
            {rows.map(e=><tr key={e.key}><td>{when(e.at)}</td><td>{e.source}</td><td>{e.message}</td></tr>)}
            {!rows.length && <tr><td colSpan={3}>Chưa có sự kiện gần đây cho sản phẩm này.</td></tr>}
          </tbody>
        </table>
      </div>
    </section>
  </div>
}

const styles = `
.uc01-manual{display:grid;gap:14px;min-width:0;grid-template-columns:minmax(0,1fr)}
.uc01-manual section{margin:0;padding:16px 18px;min-width:0}
.uc01-manual h2{font-size:16px;margin:0 0 10px}
.uc01-controls{display:grid;grid-template-columns:minmax(0,7fr) minmax(245px,3fr);gap:14px}
.uc01-controls form{display:grid;grid-template-columns:minmax(140px,1fr) minmax(120px,.58fr) auto;gap:12px;align-items:end}
.uc01-controls label{display:grid;gap:5px;min-width:0;font-weight:600}
.uc01-controls select,.uc01-controls input{width:100%;min-width:0;height:40px;font-weight:400}
.uc01-controls button.primary{min-height:40px;justify-content:center}
.uc01-service{display:flex;align-items:center;justify-content:space-between;gap:12px}
.uc01-service small{display:block;margin-top:5px}
.uc01-service button[role=switch]{width:48px;height:27px;min-width:48px;padding:3px;border-radius:20px;background:#64748b;border:0;display:block}
.uc01-service button[aria-checked=true]{background:#087653}
.uc01-service button[role=switch] span{display:block;width:21px;height:21px;background:white;border-radius:50%;transition:transform .16s}
.uc01-service button[aria-checked=true] span{transform:translateX(21px)}
.uc01-manual button:disabled{cursor:not-allowed;opacity:.56}
.uc01-manual :focus-visible{outline:3px solid #2877ad;outline-offset:3px}
.uc01-banner{display:flex;gap:10px;align-items:center;flex-wrap:wrap;border-radius:10px;border-left:4px solid currentColor;padding:13px 16px}
.uc01-banner b{font-size:16px;margin-right:8px}
.uc01-manual .sync{background:#e2f6ed;color:#066246}
.uc01-manual .diff{background:#fee7e7;color:#a11b23}
.uc01-pill{display:inline-block;font-weight:600;border-radius:20px;padding:3px 10px;white-space:nowrap}
.uc01-scroll{overflow:auto;max-height:clamp(190px,31vh,370px)}
.uc01-scroll.uc01-log{max-height:clamp(150px,24vh,260px)}
.uc01-scroll table{width:100%;font-variant-numeric:tabular-nums}
.uc01-scroll th,.uc01-scroll td{padding:8px 12px;text-align:left}
.uc01-scroll th{position:sticky;top:0;z-index:1;background:#eff4f7;white-space:nowrap}
.uc01-scroll:not(.uc01-log) :is(td,th):nth-child(n+3){text-align:center}
.uc01-scroll .uc01-chosen td{background:#edf7ff;font-weight:600}
.uc01-scroll .uc01-chosen td:first-child{box-shadow:inset 3px 0 #1975ae}
@media(max-width:1100px){.uc01-controls{grid-template-columns:1fr}.uc01-service{padding-block:10px!important}}
@media(max-width:740px){.uc01-controls form{grid-template-columns:1fr}.uc01-manual section{padding:12px}}
`
