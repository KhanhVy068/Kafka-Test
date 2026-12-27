import React,{useState,useEffect} from "react"
import {api,post,useData,live,job,Alert,Badge,Table,fmt,arr,when} from "./shared"
import {Notice,Cards,Metrics,Plot,broker,list,ratio} from "./Cluster"
import {useMonitor,useFrozenValue} from "./LiveMonitor"

const fields=[
  ["count","Tổng đơn",300,10000],["rate","Đơn / giây",3,1000],
  ["hold","Thời gian dừng (giây)",25,120]
] as const
const criteria={leader:"Leader thay đổi",shrink:"ISR giảm",sent:"Tiếp tục nhận đơn",processed:"Inventory tiếp tục xử lý",
 target:"Partition mục tiêu nhận đơn",online:"Broker trở lại",restored:"ISR phục hồi đầy đủ",missing:"Không thiếu Order ID",
 duplicate:"Không trùng Order ID",decisions:"Quyết định thanh toán khớp",stock:"Inventory và Stock View khớp tồn và version"}
const comparison={active:"Broker online",leader:"Partition Leader",isr:"ISR partition",topic_urp:"URP topic đơn hàng",urp:"URP phạm vi giám sát",sent:"Đã ACK",processed:"Đã xử lý",consumer_lag:"Lag topic đơn hàng",producer_rate:"ACK/s",consumer_rate:"Xử lý/s"}
const milestones={stopped:"Dừng",switch:"Đổi Leader",online:"Trở lại",restored:"Đủ ISR"}

function Timeline({s}:any){
 const delta=s.offline_delta||{}
 const steps=[
  ["prepare","Chuẩn bị",s.samples?.some(x=>x.sent!=null)],
  ["sending","Phát đơn",s.samples?.some(x=>x.sent>0)],
  ["stopping","Yêu cầu dừng broker",s.stop_requested_at],
  ["stopped","Broker offline",s.offline_observed_at],
  ["election","Phát hiện Leader mới",s.switch_at],
  ["shrink","ISR giảm",s.shrink_at],
  ["continuity","Producer tiếp tục nhận ACK",delta.sent>0],
  ["processed","Inventory tiếp tục xử lý",delta.processed>0],
  ["restarting","Khởi động lại",s.started_broker_at],
  ["sync","Replica Synchronization",s.restored_at],
  ["drain","Khôi phục hoàn tất",s.online_at&&s.restored_at],
  ["audit","Đối soát hoàn tất",s.audit]
 ]
 const index=steps.findIndex(x=>x[0]===s.stage)
 return <section><header><h2>Diễn biến sự cố</h2><Badge v={s.running?"RUNNING":s.cancelled?"STOPPED":s.ok===true?"PASS":s.ok===false?"FAIL":"—"}/></header>
 <progress className="uc03-progress" aria-label="Số bước đã xác nhận" max={steps.length} value={steps.filter(x=>x[2]).length}/>
 {s.offline_delta&&<p className="uc03-hint">Trong lúc broker dừng · {fmt(delta.sent)} ACK mới, trong đó {fmt(delta.target_sent)} trên partition mục tiêu · {fmt(delta.processed)} đơn được xử lý.</p>}
 {!s.running&&s.offline_delta&&delta.sent===0&&<p className="uc03-hint">Chưa ghi nhận ACK mới trong thời gian dừng. Hãy giảm tốc độ phát hoặc tăng số đơn để kéo dài phiên.</p>}
 <div className="timeline">{steps.map(([key,label,evidence],i)=>{
 const failed=(s.error&&s.last_stage===key)||(key==="audit"&&s.audit?.ok===false)
 const status=failed?"Thất bại":evidence?"Hoàn thành":s.running&&index===i?"Đang thực hiện":
 !s.run_id||s.running&&index<i?"Chờ thực hiện":"Chưa đủ dữ liệu"
 return <div key={key}><small>{i+1} · {label}</small><span className={"tag "+(failed?"bad":evidence?"good":status==="Đang thực hiện"?"warn":"")}>{status}</span>
 {typeof evidence==="string"&&<small>{when(evidence)}</small>}</div>
 })}</div></section>
}

function Report({s}:any){
 const points=arr(s.samples), last=points.at(-1)||{}, a=s.audit, m=a?.session, snaps=s.snapshots||{}
 const marks=Object.entries(milestones).filter(([k])=>s.marks?.[k]!=null).map(([k,v])=>[s.marks[k],v])
 const url="/api/v1/uc03/result/"+s.run_id
 return <>
 <section><header><h2>{s.run_id} · {s.product}</h2><Badge v={s.running?s.sale_status||s.stage:s.cancelled?"STOPPED":s.ok?"PASS":"FAIL"}/></header>
 <Alert v={s.error}/>
 <small>{s.target} · {when(s.started_at||m?.started_at)} → {when(s.ended_at||m?.ended_at)}</small>
 <Metrics items={[[ "Attempted",last.attempted],["Sent · ACK",last.sent],["Processed",last.processed],["Pending Orders",last.pending_orders],
 ["Unconfirmed",last.unconfirmed],["Producer / giây",last.producer_rate],["Consumer / giây",last.consumer_rate],["Consumer Lag",last.consumer_lag],
 ["Peak Lag",last.peak_lag],["Broker dừng",broker(s.broker)],["Leader trước",broker(s.old_leader??(s.options?null:s.broker))],["Leader mới",broker(s.new_leader)],
 ["Chuyển Leader quan sát (s)",s.stop_to_observed_switch_s],["Khôi phục ISR (s)",s.start_to_full_isr_s]]}/>
 <small>Thời gian chuyển Leader tính từ yêu cầu dừng đến lúc Dashboard quan sát Leader mới. Phục hồi ISR tính từ yêu cầu khởi động lại đến lúc quan sát đủ ISR.</small>
 <Table cols={["Yêu cầu dừng","Xác nhận dừng","Leader mới","Khởi động lại","Broker online","Đủ ISR"]} rows={[[s.stop_requested_at,s.stopped_at,s.switch_at,s.started_broker_at,s.online_at,s.restored_at].map(when)]}/>
 </section>

 <small>{marks.map(([,label],i)=>(i+1)+" · "+label).join("     ")}</small>
 <div className="plots">
 {Object.entries({"Đơn tích lũy":{sent:"ACK",processed:"Xử lý"},"Consumer Lag":{consumer_lag:"Lag"},
 "Broker hoạt động":{active:"Broker"},"ISR mục tiêu":{isr:"ISR"},"Tốc độ · đơn/giây":{producer_rate:"Producer",consumer_rate:"Consumer"}})
 .map(([title,keys])=><Plot key={title} title={title} keys={keys} marks={marks} data={points}/>)}
 </div>
 <section><h2>So sánh các mẫu quan sát</h2><Table cols={["Chỉ số","Trước sự cố","Trong sự cố","Sau phục hồi"]}
 rows={Object.entries(comparison).map(([k,v])=>[v,...["before","during","after"].map(t=>snaps[t]?.[k])])}/></section>
 {!s.running&&<section><header><h2>Đối soát</h2><div className="row">{["json","csv"].map(f=><a className="download" key={f} href={url+"?download=true&format="+f}>Tải {f.toUpperCase()}</a>)}</div></header>
 {a?<><Metrics items={[[ "Yêu cầu",m.count],["Kafka ACK",m.sent],["Inventory",m.processed],["Thanh toán thành công",a.success],
 ["Thanh toán thất bại",a.failure??m.inventory?.payment_failure],["Thông báo",a.notifications??m.inventory?.notifications],["ID thiếu",a.missing],["ID trùng",a.duplicate],
 ["Quyết định sai",a.bad_decisions?.length],["Tồn ban đầu",m.initial_stock],["Kỳ vọng",a.expected_stock],["Thực tế",a.stock?.stock],
 ["Stock View",a.view?.stock],["Version kho",a.stock?.version],["Version view",a.view?.version]]}/>
 <small>Thanh toán thất bại là kết quả nghiệp vụ. Đơn tương ứng cần được hoàn kho.</small></>:<p>Chưa có báo cáo đối soát</p>}
 <Table cols={["Tiêu chí","Kết quả"]} rows={Object.entries(criteria).map(([k,v])=>[v,<Badge v={s.criteria?.[k]==null?"Chưa đủ dữ liệu":s.criteria[k]?"PASS":"FAIL"}/>])}/>
 </section>}
 </>
}

export function Failover(){
 const m=useMonitor(), c=m.sample, ws=live("uc03"), rest=useData(ws?"":"uc03/status",2000)
 const s=useFrozenValue(ws||rest.d,"uc03"), j=job(), h=useData("uc03/history")
 const [mode,M]=useState("auto"),[part,P]=useState(0),[node,N]=useState(""),[topic,T]=useState(""),[selected,S]=useState(""),[msg,A]=useState("")
 const [count,setCount]=useState(String(fields[0][2])), [qty,setQty]=useState("1")
 const [rate,setRate]=useState(String(fields[1][2]))
 const [hold,setHold]=useState(String(fields[2][2]))
 const [stock,setStock]=useState(""), [threshold,setThreshold]=useState("")
 const [pending,setPending]=useState("")
 const running=s?.running, manual=(running?s.options.mode:mode)==="manual", orders=c?.names?.orders
 const target=running?s.options.partition:part, p=c?.rows?.[orders+":"+target], shown=(m.demo&&m.scope.topic)||topic||orders
 const shownParts=arr(c?.partitions).filter((row)=>row.topic===shown)
 const requiredStock=Number(count)*Number(qty)
 const autoThreshold=Math.max(1,Math.min(100,Math.floor(Number(count)/10)))
 const opt=running?s.options:null
 const waiting=!!pending&&pending!==s?.run_id
 const id=selected||(!running?s?.run_id:"")||(!s?.run_id?h.d?.find(x=>!x.running)?.run_id:"")
 const result=useData(id?"uc03/result/"+id:""), report=useFrozenValue(selected?result.d:running?s:result.d,id)
 const eligible=m.phase==="LIVE"&&c?.control_available&&c.expected===3, chosen=running&&s.broker!=null?String(s.broker):node||String(p?.leader??"")
 useEffect(()=>{
   if(s?.run_id===pending) setPending("")
   if(s?.running===false) h.reload()
   if(s?.running) S("")
 },[s?.running,s?.run_id,pending])
 useEffect(()=>{
   if(!waiting) return
   const timer=setTimeout(()=>{setPending("");h.reload()},15000)
   return ()=>clearTimeout(timer)
 },[waiting])
 useEffect(()=>{if(!eligible||running||c?.status!=="ONLINE") A("")},[eligible,running,c?.status])
 function command(path:string){
   j.run(async()=>{A("");await post("uc03/"+path)})
 }
 const topology = <>
 <section className="monitor-panel"><header><h2>Kafka Cluster · {shown ?? "—"}</h2>
 <select value={shown||""} onChange={e=>T(e.target.value)}>{[...new Set(arr(c?.partitions).map(x=>x.topic))].map(t=><option key={t}>{t}</option>)}</select></header>
 {report&&<div className="flow" aria-live="polite">
 <span>{report.run_id} · {report.target} · Leader trước <b>{broker(report.old_leader)}</b></span>
 <span>→ Leader mới <b>{broker(report.new_leader)}</b></span>
 <span>ACK <strong>{fmt(report.samples?.at(-1)?.sent)}</strong></span>
 <span>Đã xử lý <strong>{fmt(report.samples?.at(-1)?.processed)}</strong></span>
 </div>}
 <Metrics items={[["Broker online",c?.active],["Broker offline",c?.observed?c.expected-c.active:null],["Controller",broker(c?.controller)],
 ["Replica trong ISR · topic",shownParts.length?shownParts.reduce((n,x)=>n+x.isr.length,0):null],
 ["URP · topic",shownParts.length?shownParts.filter(x=>x.isr.length<x.rf).length:null],["URP · phạm vi giám sát",c?.urp],
 ["Offline partitions · topic",shownParts.length?shownParts.filter(x=>x.leader==null).length:null],["Offline partitions · phạm vi giám sát",c?.offline]]}/>
 <Table cols={["Partition","Leader trước","Leader hiện tại","Replicas","ISR","Min ISR","Trạng thái"]}
 rows={shownParts.map(x=>["P"+x.partition,broker(x.leader_before),<span className="tag lead">{broker(x.leader)}</span>,list(x.replicas),
   ratio(x)+" · "+list(x.isr),x.minimum,<Badge v={x.status}/>])}/>
 </section>
 <Cards c={c} topic={shown} selected={shown===orders?target:null}/>
 </>
 return <>
 {m.demo && topology}
 <section className="uc03">
 <header><h2>Chuyển Leader và phục hồi broker</h2>
 <span className={"tag "+(eligible?"good":"warn")}>Broker Control · {eligible?"Đã kết nối":c?"Chỉ quan sát":"Đang kết nối"}</span></header>
 <Notice c={c}/>
 <Alert v={!s?"Đang kết nối UC03…":!eligible?(c?.control_reason||"Đang xác minh quyền điều khiển broker."):""}/>
 <form onInvalidCapture={e=>{
  const advanced=(e.target as HTMLElement).closest("details")
  if(advanced) advanced.open=true
 }} onSubmit={e=>{
  e.preventDefault()
  if(!eligible||running||waiting||!s||c.status!=="ONLINE"||!p) return
  const form=new FormData(e.currentTarget)
  const body={mode,partition:part,product:String(form.get("product")||"P"),
    count:Number(count),rate:Number(form.get("rate")),hold:Number(form.get("hold")),
    quantity:Number(qty),stock:Number(stock||requiredStock),
    threshold:manual?autoThreshold:Number(threshold||autoThreshold)}
  j.run(async()=>{
    A("")
    const run=await post("uc03/start",body)
    setPending(run.run_id)
    S("");N("");T("")
  })
 }}>
 <fieldset disabled={running||waiting||j.busy||!!m.held} className="uc03-config">
 <label>Preset<select value="" onChange={(e)=>{
   if(!e.target.value) return
   const [count,rate,hold]=e.target.value.split("/")
   setCount(count);setRate(rate);setHold(hold)
 }}><option value="">Chọn để điền số đơn, tốc độ và thời gian dừng</option>
 <option value="300/3/25">Demo nhanh · 300 đơn / 3 mỗi giây / dừng 25 giây</option>
 <option value="500/5/40">Demo thuyết trình · 500 đơn / 5 mỗi giây / dừng 40 giây</option></select></label>
 <div className="scenario">
 {fields.map(([k,label,value,max])=><label key={k}>{label}
 <input name={k} type="number" required min={k==="hold"?5:k==="count"?2:1} max={max}
 {...(k==="count"?{value:opt?.count??count,onChange:e=>setCount(e.target.value)}:
 k==="rate"?{value:opt?.rate??rate,onChange:e=>setRate(e.target.value)}:
 {value:opt?.[k]??hold,onChange:e=>setHold(e.target.value)})}/></label>)}
 <label>Partition mục tiêu<select value={target} onChange={e=>{P(+e.target.value);N("");T("")}}>{!p&&<option value={target}>P{target} · Chờ dữ liệu</option>}{arr(c?.partitions).filter(x=>x.topic===orders).map(x=><option key={x.partition} value={x.partition}>{orders} · P{x.partition}</option>)}</select></label>
 <label>Chế độ<select value={running?s.options.mode:mode} onChange={e=>M(e.target.value)}><option value="auto">Tự động</option><option value="manual">Thủ công</option></select></label>
 </div>
 <details>
 <summary>Cấu hình nâng cao</summary>
 <div className="scenario">
 <label>Tiền tố mã sản phẩm<input key={running?s.run_id:"draft"} name="product" required pattern="[A-Za-z0-9_\-]{1,28}" defaultValue={opt?.product||"P"}/></label>
 <label>SL / đơn<input type="number" required min="1" max="1000" value={opt?.quantity??qty} onChange={e=>setQty(e.target.value)}/></label>
 <label>Tồn kho ban đầu<input type="number" min={requiredStock} max="2147483647" placeholder={"Tự động · "+requiredStock} value={opt?.stock??stock} onChange={e=>setStock(e.target.value)}/></label>
 {!manual&&<label>Ngưỡng ACK<input type="number" min="1" max={Math.max(1,Number(count)-1)} placeholder={"Tự động · "+autoThreshold} value={opt?.threshold??threshold} onChange={e=>setThreshold(e.target.value)}/></label>}
 </div>
 <small>Mỗi phiên tạo một mã riêng. Để trống tồn kho để tự tính đủ cho mọi đơn.</small>
 </details>
 </fieldset>
 {!running&&Number(count)>0&&Number(qty)>0&&<small>Thời gian phát dự kiến · {Math.ceil(Number(count)/Number(rate||1))} giây</small>}
 <p className="uc03-hint">{manual?"Chọn dừng Leader khi đang phát đơn. Broker tự khởi động lại khi hết thời gian dừng.":
 "Sau "+fmt(opt?.threshold??Number(threshold||autoThreshold))+" ACK, hệ thống sẽ dừng Leader của P"+target+" rồi tự khởi động lại."}</p>
 <div className="row">
 <button type="button" disabled={running||waiting||j.busy} onClick={()=>j.run(async()=>{A("");await api("uc03/check");A("Hệ thống sẵn sàng")})}>Kiểm tra hệ thống</button>
 <button className="primary" disabled={!s||!eligible||waiting||running||j.busy||c?.status!=="ONLINE"||!p}>Bắt đầu demo</button>
 <button type="button" disabled={!running||j.busy||!!m.held} onClick={()=>command("stop")}>Dừng phiên demo</button>
 {waiting&&<span role="status">Đang mở phiên {pending}…</span>}
 </div></form>
 {manual&&<><div className="row notice"><select value={chosen} disabled={s?.broker!=null&&running} onChange={e=>N(e.target.value)}>{arr(c?.brokers).map(b=><option key={b.id} value={b.id}>Broker {b.id}</option>)}</select>
 <button disabled={!eligible||!running||s.sale_status!=="RUNNING"||s.broker!=null||j.busy||!chosen||c.status!=="ONLINE"} onClick={()=>command("brokers/"+chosen+"/stop")}>Dừng Broker</button>
 <button disabled={!eligible||!running||!["stopping","election","continuity"].includes(s.stage)||j.busy} onClick={()=>command("brokers/"+s.broker+"/start")}>Khởi động lại Broker</button></div>
 {chosen&&+chosen!==p?.leader&&(!running||s?.broker==null)&&<p className="warn">Broker chọn không giữ Leader mục tiêu.</p>}</>}
 {msg&&<p role="status" className="tag good">{msg}</p>}
 <Alert v={j.error||result.e||h.e}/>
 </section>
 {report&&<Timeline s={report}/>}
 {!m.demo && topology}
 <section><h2>Sự kiện Kafka quan sát được</h2>
 <Table cols={["Thời gian","Sự kiện","Đối tượng","Thay đổi"]}
 rows={arr(c?.events).filter(x=>!shown||!x.target.includes(":")||x.target.startsWith(shown+":")).slice(0,20)
 .map(x=>[when(x.at),x.kind,x.target,x.detail])}/></section>
 <div id="report">{report?<Report s={report}/>:<p>{id?"Đang tải kết quả…":"Chưa có phiên"}</p>}</div>
 <section id="runs"><header><h2>Lịch sử demo</h2><button onClick={h.reload}>Cập nhật</button></header><Table cols={["Phiên","Sản phẩm","Bắt đầu","Kết thúc","Broker","Leader","Chuyển (s)","ISR (s)","Kết quả"]}
 rows={arr(h.d).map(x=>[<button disabled={running} onClick={()=>{S(x.running?"":x.run_id);document.getElementById("report")?.scrollIntoView()}}>{x.run_id}</button>,x.product,when(x.started_at),when(x.ended_at),broker(x.broker),broker(x.old_leader??x.broker)+" → "+broker(x.new_leader),x.stop_to_observed_switch_s,x.start_to_full_isr_s,<Badge v={x.running?"Running":x.ok?"PASS":"FAIL"}/>])}/></section>
 </>
}
