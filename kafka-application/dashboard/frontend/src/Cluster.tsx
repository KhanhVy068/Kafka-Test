import React,{useState} from "react"
import {BarChart,Bar,LineChart,Line,ReferenceLine,ResponsiveContainer,Tooltip,Legend,XAxis,YAxis,CartesianGrid} from "recharts"
import {Badge,Table,arr,fmt,when} from "./shared"
import {useMonitor} from "./LiveMonitor"

const notes = {
  Leader:"Broker xử lý đọc và ghi cho partition",
  ISR:"Các replica đang đồng bộ với Leader",
  RF:"Tổng số bản sao, bao gồm Leader",
  Lag:"Chênh lệch log end offset và offset nhóm đã commit",
  Controller:"Controller đang dẫn đầu quorum KRaft"
}
export const broker=(i:any)=>i==null?"—":"B"+i
export const list=(a:any)=>arr(a).map(broker).join(", ") || "—"
export const ratio=(p:any)=>p?p.isr.length+"/"+p.rf:"—"
export function Metrics({items}:{items:any[][]}){
  return <div className="metrics">{items.map(([k,v])=><div key={k} title={Object.entries(notes).find(([key])=>k.includes(key))?.[1]}>
    <small>{k}</small><b>{fmt(v)}</b></div>)}</div>
}
const colors=["#137a76","#db572b","#5574ac","#9159ae"]
export function Plot({title,data,keys,x="elapsed_seconds",bars=false,marks=[]}:any){
  const Chart:any=bars?BarChart:LineChart, Series:any=bars?Bar:Line
  return <section><h2>{title}</h2>{!data.length?<p>Chưa có mẫu</p>:
    <ResponsiveContainer width="100%" height={235}>
      <Chart data={data} margin={{top:24,right:20,left:0,bottom:0}}>
      <CartesianGrid vertical={false} stroke="#edf1f3"/>
      <XAxis dataKey={x} minTickGap={28} type={bars?"category":"number"} domain={bars?undefined:["dataMin","dataMax"]} tickFormatter={v=>bars?v:Math.round(v)+"s"}/>
      <YAxis width={52}/><Tooltip/><Legend/>
      {Object.entries(keys).map(([k,label],i)=><Series key={k} dataKey={k} name={label} stroke={colors[i%colors.length]} fill={colors[i%colors.length]} dot={false} strokeWidth={2} isAnimationActive={false}/>)}
      {marks.map(([v,label],i)=><ReferenceLine key={i} ifOverflow="extendDomain" x={v} stroke={colors[i%colors.length]} strokeDasharray="4 3" label={{value:i+1,position:i%2?"insideTopRight":"top",fill:colors[i%colors.length]}}/>)}
      </Chart>
    </ResponsiveContainer>}</section>
}
export function Notice({c}:any){
  const message={ONLINE:"Đủ broker và ISR",DEGRADED:"Giảm dự phòng · kiểm tra ISR",CRITICAL:"Có partition mất Leader hoặc dưới min ISR",UNKNOWN:"Chưa đủ metadata hoặc cấu hình topic"}
  return <div className="row notice"><Badge v={c?.status||"UNKNOWN"}/>
    {c?message[c.status]+(c.missing?.length?" · Thiếu "+c.missing.join(", "):""):"Đang kết nối hoặc mất kết nối WebSocket"}
    <small>{when(c?.observed)}</small></div>
}
export function Cards({c,topic,selected}:any){
  const recent = (partition: string) => c?.events?.find((event) =>
    event.target === partition && event.kind === "LEADER_CHANGED" &&
    Math.abs(Date.parse(c.sampled_at) - Date.parse(event.at)) < 4000);
  return <div className="nodes">{arr(c?.brokers).map(b=>
    <section className={"node "+b.status} key={b.id}>
      <header><h2>Broker {b.id}</h2><Badge v={b.status}/></header>
      <b>{b.host}</b> {b.id===c.controller&&<span className="tag good" title={notes.Controller}>Active Controller</span>}
      <small>Container · {b.container??"UNKNOWN"}</small>
      <Metrics items={[["Leader",b.leaders],["Follower",b.followers],["Replica",b.replicas],["Ngoài ISR",b.out]]}/>
      {topic&&arr(c.partitions).filter(p=>p.topic===topic&&p.replicas.includes(b.id)).map(p=>
        <div key={p.partition} className={"role "+(b.status==="OFFLINE"?"bad":!p.isr.includes(b.id)?"warn":p.leader===b.id?"lead":"follow")+
          (p.leader===b.id&&recent(p.topic+":"+p.partition)?" leader-change":"")}>
        P{p.partition} · {b.status==="OFFLINE"?"Không khả dụng":p.leader===b.id?"Leader":"Follower"}
        {p.isr.includes(b.id)?" · trong ISR":b.status==="OFFLINE"?" · ngoài ISR":" · ngoài ISR / đang đồng bộ"}
        {p.partition===selected?" ◀":""}</div>)}
      <small>{when(c.observed)}</small>
    </section>)}</div>
}
export function Cluster(){
  const m=useMonitor(), c=m.sample, [topic,T]=useState(""),[node,N]=useState("")
  const shown=(m.demo&&m.scope.topic)||topic;
  const parts=arr(c?.partitions), groups=Object.values(c?.groups||{})
  return <>
    <Notice c={c}/>
    <section><header><h2>Kafka Cluster</h2><small>Topic, partition và replica chỉ tính trong phạm vi demo</small></header>
      <Metrics items={[["Active Brokers",fmt(c?.active)+"/"+fmt(c?.expected)],["Active Controller",c?.controller??"UNKNOWN"],
        ["Demo Topics",c?.topics],["Partitions",c?.observed?parts.length:null],["Under-replicated",c?.urp],["Offline Partitions",c?.offline],
        ["Consumer Groups ổn định",groups.length?groups.filter(v=>v==="STABLE").length+"/"+groups.length:null],["Consumer Lag",c?.lag]]}/>
      <small>Lag cộng theo từng nhóm, topic và partition. Một đơn có thể tạo nhiều bản ghi. Dấu — khi thiếu offset.</small>
      <details><summary>Nhóm tiêu thụ và thuật ngữ</summary>
        <Table cols={["Consumer Group","Trạng thái"]} rows={Object.entries(c?.groups||{})}/>
        {Object.entries(notes).map(([k,v])=><small key={k}>{k} · {v}</small>)}</details>
    </section>
    <Cards c={c} topic={shown}/>
    <section><header><h2>Phân bổ partition</h2><div className="row">
      <select aria-label="Topic" value={topic} onChange={e=>T(e.target.value)}><option value="">Mọi topic</option>
      {[...new Set(parts.map(p=>p.topic))].map(t=><option key={t}>{t}</option>)}</select>
      <select aria-label="Broker" value={node} onChange={e=>N(e.target.value)}><option value="">Mọi broker</option>
      {arr(c?.brokers).map(b=><option value={b.id} key={b.id}>Broker {b.id}</option>)}</select></div></header>
      <Table cols={["Topic","Partition","Leader","Followers","Replicas","ISR","RF","Min ISR","Trạng thái"]}
        rows={parts.filter(p=>(!shown||p.topic===shown)&&(!node||p.replicas.includes(+node))).sort((a,b)=>a.topic.localeCompare(b.topic)||a.partition-b.partition)
        .map(p=>[p.topic,"P"+p.partition,<span className="tag lead" title={notes.Leader}>{broker(p.leader)}</span>,<span className="tag follow">{list(p.followers)}</span>,list(p.replicas),<b title={notes.ISR}>{list(p.isr)}</b>,<b title={notes.RF}>{p.rf}</b>,p.minimum,<Badge v={p.status}/>])}/>
    </section>
    <Plot title="Số replica demo theo broker" bars x="host" data={arr(c?.brokers)} keys={{leaders:"Leader",followers:"Follower",replicas:"Tổng replica"}}/>
    <section><h2>Nhật ký cluster</h2>
    <Table cols={["Thời gian","Loại sự kiện","Đối tượng","Nội dung"]} rows={arr(c?.events).map(x=>[when(x.at),x.kind,x.target,x.detail])}/></section>
  </>
}
