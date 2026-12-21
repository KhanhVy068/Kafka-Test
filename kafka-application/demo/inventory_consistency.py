"""UC01 coordinates real writes and gathers evidence, never decides Kafka alerts."""
import json
import time
from datetime import datetime
from threading import Event, Lock, Thread
from uuid import uuid4
from fastapi import HTTPException
from dashboard.backend import bridge as b, cluster, consistency as monitor, failover

from monitoring.cluster_monitor import REPORTS
ROOT=REPORTS/"uc01"
lease=ROOT/"consumer.json"
guard=Lock()
ready=Event()
active=None
utc=cluster.utc
atomic=failover.atomic
read=failover.read


def instance():
    ids=b.call(b.DC+["ps","-a","-q","stock-view"],timeout=15).split()
    if len(ids)!=1:
        raise RuntimeError("Cần đúng một Stock View Consumer")
    state=json.loads(b.call(["docker","inspect","--format","{{json .State}}",ids[0]],timeout=15))
    return dict(id=ids[0],status=state["Status"],finished=state["FinishedAt"])


def restore():
    if not lease.exists():
        return False
    saved=read(lease)
    now=instance()
    if now==saved and now["status"]=="exited":
        b.call(["docker","start",now["id"]],timeout=60)
        if instance()["status"]!="running":
            raise RuntimeError("Không thể bật lại Stock View")
    elif now["status"]!="running":
        raise RuntimeError("Container đã thay đổi ngoài phiên")
    lease.unlink()
    return True


def startup():
    if not monitor.enabled:
        return
    try:
        restore()
        for path in ROOT.glob("CDC-*/summary.json"):
            s=read(path)
            if s.get("running"):
                atomic(path,dict(s,running=False,ok=False,error="Backend gián đoạn",ended_at=utc()))
    finally:
        ready.set()


def check():
    d=monitor.current()
    if not monitor.enabled or not ready.is_set() or lease.exists():
        raise HTTPException(409,"Chưa bật Streams hoặc cần khôi phục Consumer.")
    if not d["fresh"] or d["cluster"]!="ONLINE" or d["adapter"]!="RUNNING" or d["consumer"]!="RUNNING":
        raise HTTPException(409,"Kiểm tra broker, Streams, connector, task và hai consumer.")
    if d.get("inventory") is None or d.get("stock_view") is None or not d["output"]:
        raise HTTPException(409,"Thiếu kết nối PostgreSQL hoặc output topic.")
    if any(state!="STABLE" for state in cluster.current().get("groups",{}).values()):
        raise HTTPException(409,"Chờ các nhóm ổn định.")
    return d


def synchronized(d,pid,stock,version):
    a=(d.get("inventory") or {}).get(pid,{})
    v=(d.get("stock_view") or {}).get(pid,{})
    s=d["consistency"].get(pid,{})
    return (d["fresh"] and s.get("status")=="CONSISTENT" and
            a.get("stock")==v.get("stock")==s.get("inventory_stock")==s.get("stock_view_stock")==stock
            and a.get("version")==v.get("version")==s.get("inventory_version")==s.get("stock_view_version")==version)


def audit(s,records,final):
    detected=[r for r in records if r.get("event_type")=="InventoryDiscrepancyDetected"]
    resolved=[r for r in records if r.get("event_type")=="InventoryDiscrepancyResolved"]
    duplicate=len(records)-len({(r.get("alert_id"),r.get("event_type")) for r in records})
    match=(len(detected)==len(resolved)==1 and bool(detected[0].get("alert_id"))
           and records==[detected[0],resolved[0]]
           and detected[0]["alert_id"]==resolved[0].get("alert_id")
           and detected[0].get("duration_ms",-1)>=s["threshold_ms"])
    checks=dict(initial=s.get("initial_sync",False),normal=s.get("normal_sync",False),
                stopped=s.get("stopped",False),pending=s.get("pending",False),
                evidence=s.get("mismatch_db",False),alert_pair=match,
                cdc=all(s.get(k+"_cdc") for k in ("inventory","stock_view")),
                no_duplicates=duplicate==0,restarted=s.get("restarted",False),final=bool(final))
    if s["mode"]=="auto":
        checks["expected_values"]=bool(detected and detected[0].get("inventory_stock")==30
                                      and detected[0].get("stock_view_stock")==80
                                      and detected[0].get("absolute_difference")==50)
    return dict(ok=all(checks.values()),criteria=checks,alert_count=len(detected),duplicates=duplicate,
                detection_ms=detected[0].get("duration_ms") if detected else None)


class Run:
    def __init__(self,options,threshold):
        key=uuid4().hex[:12]
        self.pid="UC01-"+key
        self.folder=ROOT/("CDC-"+key)
        self.folder.mkdir(parents=True)
        self.s=dict(run_id=self.folder.name,product_id=self.pid,started_at=utc(),running=True,
                    ok=False,threshold_ms=threshold,**options)
        self.stop=Event()
        self.done=Event()
        self.lock=Lock()
        self.seen=set()
        self.alerts=[]
        self.events=[]
        self.stock=options["initial"]
        self.version=0
        self.manual=options["mode"]=="manual"
        for name in ("events","cdc-events","consistency","alerts"):
            (self.folder/(name+".jsonl")).touch()
        self.mark("create")

    def log(self,name,row):
        with (self.folder/(name+".jsonl")).open("a",encoding="utf8") as f:
            f.write(json.dumps(row,ensure_ascii=False)+"\n")

    def mark(self,phase,**values):
        row=dict(at=utc(),phase=phase,**values)
        self.events.append(row)
        self.log("events",row)
        self.s.update(stage=phase,**values)
        atomic(self.folder/"summary.json",self.s)

    def observe(self):
        d=monitor.current()
        for key,file in (("cdc","cdc-events"),("recent","consistency"),("alerts","alerts")):
            for r in d[key]:
                token=(r["topic"],r["partition"],r["offset"])
                if r["product_id"]!=self.pid or token in self.seen:
                    continue
                self.seen.add(token)
                self.log(file,r)
                v=r["value"] or {}
                if key=="cdc" and v.get("op")=="u" and (v.get("after") or {}).get("version")==self.version:
                    self.s[r["kind"]+"_cdc"]=True
                if key=="alerts":
                    self.alerts.append(v)
                    if v.get("status")=="INCONSISTENT":
                        self.mark("alert",detected_at=v["timestamp"],detection_ms=v["duration_ms"])
                    elif v.get("status")=="RESOLVED":
                        self.mark("resolved",resolved_at=v["timestamp"])
                if key=="recent" and v.get("status")=="PENDING" and self.s.get("stopped"):
                    self.mark("pending",pending=True,first_mismatch_at=v["first_mismatch_at"])
        a=(d.get("inventory") or {}).get(self.pid,{})
        v=(d.get("stock_view") or {}).get(self.pid,{})
        if self.s.get("stopped") and not self.s.get("restarted") and a and v:
            if a["stock"]==self.stock and a["stock"]!=v["stock"] and (self.manual or (self.stock,v["stock"])==(30,80)):
                self.s.update(mismatch_db=True,during=dict(inventory=a,stock_view=v))
        self.s.update(inventory=a,stock_view=v,output=d["consistency"].get(self.pid))
        return d

    def wait(self,predicate,seconds=100):
        end=time.monotonic()+seconds
        while not self.stop.is_set():
            d=self.observe()
            if predicate(d):
                return d
            if time.monotonic()>=end:
                raise TimeoutError("Quá hạn ở bước "+self.s["stage"])
            self.stop.wait(.4)
        raise InterruptedError("Đã dừng demo")

    def synced(self,d):
        return synchronized(d,self.pid,self.stock,self.version)

    def update(self,stock):
        if stock==self.stock:
            raise ValueError("Cần thay đổi tồn kho")
        row=b.product("update_stock",product_id=self.pid,stock=stock,expected_version=self.version)
        self.stock,self.version=stock,row["version"]
        self.s.update(inventory_cdc=False,stock_view_cdc=False)
        self.mark("changed",new_stock=stock,version=self.version)

    def pause(self):
        if self.s.get("stopped") or not self.synced(monitor.current()):
            raise ValueError("Cần đồng bộ trước khi dừng, chỉ một sự cố mỗi phiên")
        before=instance()
        if before["status"]!="running":
            raise ValueError("Consumer không chạy")
        b.call(["docker","stop","-t","20",before["id"]],timeout=50)
        after=instance()
        if after["id"]!=before["id"] or after["status"]!="exited":
            raise RuntimeError("Không xác nhận được Consumer đã dừng")
        atomic(lease,after)
        self.mark("stopped",stopped=True,stopped_at=utc())

    def resume(self):
        started=utc()
        if not restore():
            raise ValueError("Phiên không sở hữu Consumer đã dừng")
        self.mark("restarted",restarted=True,start_requested_at=started)

    def command(self,cmd,stock=None):
        with self.lock:
            if not self.manual or not self.s.get("initial_sync") or self.stop.is_set() or not self.s["running"]:
                raise ValueError("Cần phiên thủ công đang sẵn sàng")
            if cmd=="update":
                self.update(stock)
            elif cmd=="pause":
                self.pause()
            elif cmd=="resume":
                self.resume()

    def execute(self):
        try:
            b.product("create_product",product_id=self.pid,product_name="CDC "+self.pid,stock=self.stock)
            self.wait(self.synced)
            self.mark("initial",initial_sync=True)
            if self.manual:
                end=time.monotonic()+900
                while not self.stop.wait(.5):
                    with self.lock:
                        d=self.observe()
                        if not self.s.get("stopped") and self.version and self.synced(d) and not self.s.get("normal_sync"):
                            self.mark("normal",normal_sync=True)
                        if self.s.get("restarted") and self.synced(d) and self.s.get("resolved_at"):
                            break
                    if time.monotonic()>end:
                        raise TimeoutError("Phiên thủ công quá 15 phút")
                if self.stop.is_set():
                    raise InterruptedError("Đã dừng demo")
            else:
                self.update(80)
                self.wait(self.synced)
                self.mark("normal",normal_sync=True)
                if self.alerts:
                    raise RuntimeError("Có cảnh báo trước bước mô phỏng sự cố")
                self.pause()
                self.update(30)
                self.wait(lambda d:self.s.get("pending") and self.s.get("mismatch_db"))
                self.wait(lambda d:self.s.get("detected_at"),self.s["threshold_ms"]/1000+100)
                until=datetime.fromisoformat(self.s["first_mismatch_at"]).timestamp()+self.s["hold"]
                self.wait(lambda d:time.time()>=until and d["fresh"],self.s["hold"]+120)
                self.resume()
            d=self.wait(lambda d:self.synced(d) and self.s.get("resolved_at") and d["consumer"]=="RUNNING")
            recovery=round((datetime.fromisoformat(utc())-datetime.fromisoformat(self.s["start_requested_at"])).total_seconds()*1000)
            self.mark("synced",recovery_ms=recovery)
            previous=d["observed"]
            self.wait(lambda d:self.synced(d) and d["observed"]!=previous)
            self.s.update(audit(self.s,self.alerts,self.synced(self.observe())))
        except Exception as exc:
            detail=exc.detail if isinstance(exc,HTTPException) else str(exc) if isinstance(exc,(TimeoutError,InterruptedError,ValueError,RuntimeError)) else type(exc).__name__
            self.s.update(error=detail,failed_stage=self.s["stage"],ok=False)
        finally:
            self.stop.set()
            try:
                with self.lock:
                    if lease.exists():
                        restore()
                        self.mark("cleanup")
            except Exception:
                self.s.update(error="Cần khôi phục Stock View",ok=False)
            try:
                if "criteria" not in self.s:
                    self.s.update(audit(self.s,self.alerts,False))
                self.s.update(ended_at=utc(),running=False)
                self.mark("done")
                atomic(self.folder/"audit.json",dict(self.s,alerts=self.alerts))
            finally:
                self.done.set()
                failover.sale_lock.release()


def launch(options):
    global active
    with guard:
        if not failover.sale_lock.acquire(False):
            raise HTTPException(409,"Đã có phiên UC01, UC02 hoặc UC03")
        try:
            d=check()
            active=Run(options,d["streams"]["threshold_ms"])
            Thread(target=active.execute,daemon=True).start()
            return active.s.copy()
        except Exception:
            failover.sale_lock.release()
            raise
