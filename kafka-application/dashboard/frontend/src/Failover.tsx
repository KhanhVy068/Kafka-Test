import React,{useState,useEffect} from "react"
import {api,post,useData,live,job,Alert,Badge,Table,fmt,arr,when} from "./shared"
import {Notice,Cards,Metrics,Plot,broker,list,ratio} from "./Cluster"

const fields=[
  ["stock","Tồn kho",2000,2147483647],["count","Tổng đơn",1000,10000],
  ["rate","Đơn / giây",10,1000],["quantity","SL / đơn",1,1000],
  ["threshold","Ngưỡng ACK",100,10000],["hold","Giữ dừng tối đa (s)",25,120]
] as const
const criteria={leader:"Leader thay đổi",shrink:"ISR giảm",sent:"Tiếp tục nhận đơn",processed:"Inventory tiếp tục xử lý",
 target:"Partition mục tiêu nhận đơn",online:"Broker trở lại",restored:"ISR phục hồi đầy đủ",missing:"Không thiếu Order ID",
 duplicate:"Không trùng Order ID",decisions:"Quyết định thanh toán khớp",stock:"Inventory và Stock View khớp tồn và version"}
const comparison={active:"Active Brokers",leader:"Partition Leader",isr:"ISR",urp:"Under-replicated",sent:"Đã ACK",processed:"Đã xử lý",consumer_lag:"Consumer Lag",producer_rate:"ACK/s",consumer_rate:"Xử lý/s"}
const milestones={stopped:"Dừng",switch:"Đổi Leader",online:"Trở lại",restored:"Đủ ISR"}

function Timeline({s}:any){
 const delta=s.offline_delta||{}
 const steps=[
  ["prepare","Chuẩn bị",s.samples?.some(x=>x.sent!=null)],
  ["sending","Phát đơn",s.samples?.some(x=>x.sent>0)],
  ["stopping","Broker ngừng hoạt động",s.stopped_at],
  ["election","Leader Election",s.switch_at],
  ["continuity","Duy trì xử lý",delta.sent>0&&delta.processed>0],
  ["restarting","Khởi động lại",s.started_broker_at],
  ["sync","Replica Synchronization",s.restored_at],
  ["drain","Khôi phục hoàn tất",s.online_at&&s.restored_at],
  ["audit","Đối soát",s.audit?.ok]
 ]
 const index=steps.findIndex(x=>x[0]===s.stage)
 return <section><h2>Diễn biến sự cố</h2><div className="timeline">{steps.map(([key,label,evidence],i)=>{
 const failed=(s.error&&s.last_stage===key)||(key==="audit"&&s.audit?.ok===false)
 const status=failed?"Thất bại":evidence?"Hoàn thành":s.running&&index===i?"Đang thực hiện":
 !s.run_id||s.running&&index<i?"Chờ thực hiện":"Chưa đủ dữ liệu"
 return <div key={key}><small>{i+1} · {label}</small><span className={"tag "+(failed?"bad":evidence?"good":status==="Đang thực hiện"?"warn":"")}>{status}</span></div>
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
 <small>Đo từ lúc yêu cầu Docker đến mẫu quan sát, gồm cả độ trễ lấy mẫu.</small>
 <Table cols={["Yêu cầu dừng","Xác nhận dừng","Leader mới","Khởi động lại","Broker online","Đủ ISR"]} rows={[[s.stop_requested_at,s.stopped_at,s.switch_at,s.started_broker_at,s.online_at,s.restored_at].map(when)]}/>
 </section>
 <Timeline s={s}/>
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
 const c=live("cluster"), s=live("uc03"), j=job(), h=useData("uc03/history")
 const [mode,M]=useState("auto"),[part,P]=useState(0),[node,N]=useState(""),[topic,T]=useState(""),[selected,S]=useState(""),[msg,A]=useState("")
 const running=s?.running, manual=(running?s.options.mode:mode)==="manual", orders=c?.names?.orders
 const target=running?s.options.partition:part, p=c?.rows?.[orders+":"+target], shown=topic||orders
 const id=selected||(!running?s?.run_id:"")||(!s?.run_id?h.d?.find(x=>!x.running)?.run_id:"")
 const result=useData(id?"uc03/result/"+id:""), report=selected?result.d:running?s:result.d
 const eligible=c?.control_available&&c.expected===3, chosen=running&&s.broker!=null?String(s.broker):node||String(p?.leader??"")
 useEffect(()=>{if(s?.running===false) h.reload()},[s?.running])
 function command(path:string){
   j.run(async()=>{A("");await post("uc03/"+path)})
 }
 return <>
 <section><header><h2>Duy trì xử lý đơn hàng khi Broker gặp sự cố</h2><small>Broker Failover & Recovery</small></header>
 <Notice c={c}/>
 <Alert v={!s?"Đang kết nối UC03…":!eligible?(c?.control_reason||"Đang xác minh quyền điều khiển broker."):""}/>
 <form onSubmit={e=>{
  e.preventDefault()
  const body:any=Object.fromEntries(new FormData(e.currentTarget))
  for(const [k] of fields) body[k]=Number(body[k])
  j.run(async()=>{A("");await post("uc03/start",{...body,mode,partition:part});S("");N("")})
 }}>
 <fieldset className="scenario" disabled={running||j.busy} key={s?.run_id}>
 <label>Tiền tố mã sản phẩm riêng<input name="product" required pattern="[A-Za-z0-9_\\-]{1,28}" defaultValue={s?.options?.product||"P"}/></label>
 {fields.map(([k,label,value,max])=><label key={k}>{label}<input name={k} type="number" required min={k==="hold"?5:k==="count"?2:1} max={max} defaultValue={s?.options?.[k]??value} readOnly={manual&&k==="threshold"}/></label>)}
 <label>Partition mục tiêu<select value={target} onChange={e=>P(+e.target.value)}>{arr(c?.partitions).filter(x=>x.topic===orders).map(x=><option key={x.partition} value={x.partition}>{orders} · P{x.partition}</option>)}</select></label>
 <label>Chế độ<select value={running?s.options.mode:mode} onChange={e=>M(e.target.value)}><option value="auto">Tự động</option><option value="manual">Thủ công</option></select></label>
 </fieldset>
 <small>Tồn kho phải đủ cho mọi đơn. Chế độ thủ công tự khởi động lại broker khi hết thời gian giữ dừng.</small>
 <div className="row">
 <button type="button" disabled={j.busy} onClick={()=>j.run(async()=>{A("");await api("uc03/check");A("Hệ thống sẵn sàng")})}>Kiểm tra hệ thống</button>
 <button className="primary" disabled={!s||!eligible||running||j.busy||c?.status!=="ONLINE"||!p}>Bắt đầu demo</button>
 <button type="button" disabled={!running||j.busy} onClick={()=>command("stop")}>Dừng phiên demo</button>
 <button type="button" onClick={()=>{S("");result.reload();document.getElementById("report")?.scrollIntoView()}}>Xem kết quả</button>
 <button type="button" onClick={()=>{h.reload();document.getElementById("runs")?.scrollIntoView()}}>Xem lịch sử</button>
 </div></form>
 {manual&&<><div className="row notice"><select value={chosen} disabled={s?.broker!=null&&running} onChange={e=>N(e.target.value)}>{arr(c?.brokers).map(b=><option key={b.id} value={b.id}>Broker {b.id}</option>)}</select>
 <button disabled={!eligible||!running||s.sale_status!=="RUNNING"||s.broker!=null||j.busy||!chosen||c.status!=="ONLINE"} onClick={()=>command("brokers/"+chosen+"/stop")}>Dừng Broker</button>
 <button disabled={!eligible||!running||!["stopping","election","continuity"].includes(s.stage)||j.busy} onClick={()=>command("brokers/"+s.broker+"/start")}>Khởi động lại Broker</button></div>
 {chosen&&+chosen!==p?.leader&&(!running||s?.broker==null)&&<p className="warn">Broker chọn không giữ Leader mục tiêu.</p>}</>}
 <p>{msg}</p><Alert v={j.error||result.e||h.e}/>
 </section>
 <section><header><h2>Cluster hiện tại · {orders} P{target}</h2>
 <select value={shown||""} onChange={e=>T(e.target.value)}>{[...new Set(arr(c?.partitions).map(x=>x.topic))].map(t=><option key={t}>{t}</option>)}</select></header>
 <Metrics items={[["Active Brokers",c?.active],["Offline Brokers",c?.observed?c.expected-c.active:null],["Active Controller",c?.controller],["RF",p?.rf],["ISR",ratio(p)],["Min ISR",p?.minimum],["Under-replicated",c?.urp],["Offline Partitions",c?.offline]]}/>
 {arr(c?.partitions).filter(x=>x.topic===shown).map(x=><div key={x.partition} className="flow">P{x.partition} · {x.leader==null?"Không có Leader":<><span>Producer →</span><b>Leader {broker(x.leader)}</b>→ Consumer · Sao chép → <b>{list(x.followers.filter(i=>x.isr.includes(i)))}</b></>}</div>)}
 </section>
 <Cards c={c} topic={shown} selected={shown===orders?target:null}/>
 <div id="report">{report?<Report s={report}/>:<p>{id?"Đang tải kết quả…":"Chưa có phiên"}</p>}</div>
 <section id="runs"><h2>Lịch sử demo</h2><Table cols={["Phiên","Sản phẩm","Bắt đầu","Kết thúc","Broker","Leader","Chuyển (s)","ISR (s)","Kết quả"]}
 rows={arr(h.d).map(x=>[<button onClick={()=>{S(x.running?"":x.run_id);document.getElementById("report")?.scrollIntoView()}}>{x.run_id}</button>,x.product,when(x.started_at),when(x.ended_at),broker(x.broker),broker(x.old_leader??x.broker)+" → "+broker(x.new_leader),x.stop_to_observed_switch_s,x.start_to_full_isr_s,<Badge v={x.running?"Running":x.ok?"PASS":"FAIL"}/>])}/></section>
 </>
}
