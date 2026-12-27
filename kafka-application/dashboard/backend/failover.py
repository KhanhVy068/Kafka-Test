"""Single-worker orchestration. Only a confirmed stop grants a recovery lease."""
import csv
import io
import json
import re
import subprocess
import time
from contextlib import contextmanager
import os
from threading import Event, Lock, Thread
from typing import Literal

from fastapi import APIRouter, HTTPException, Response
from pydantic import BaseModel, ConfigDict, Field, model_validator

from demo.broker_failover import Trial, REPORT, audit, save, utc, lab, control
from monitoring.replication_monitor import progress
from monitoring.partition_monitor import TARGET
from . import bridge as b, cluster

router = APIRouter(prefix="/uc03")
sale_lock = Lock()
guard = Lock()
active = None
lease = REPORT/"recovery.json"
ready = Event()


@contextmanager
def exclusive_dashboard():
    """Do not mistake another live dashboard's session for an interrupted run."""
    if not (cluster.LOCAL or cluster.REMOTE_CLUSTER):
        yield
        return
    REPORT.mkdir(parents=True,exist_ok=True)
    with (REPORT/"dashboard.lock").open("a+b") as f:
        f.seek(0)
        if os.name=="nt":
            import msvcrt
            msvcrt.locking(f.fileno(),msvcrt.LK_NBLCK,1)
        else:
            import fcntl
            fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
        yield


class Options(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    product: str = Field(default="P", pattern="^[A-Za-z0-9_-]{1,28}$")
    stock: int = Field(default=2000, ge=1, le=2147483647)
    count: int = Field(default=1000, ge=2, le=10000)
    rate: int = Field(default=10, ge=1, le=1000)
    quantity: int = Field(default=1, ge=1, le=1000)
    threshold: int = Field(default=100, ge=1)
    hold: int = Field(default=25, ge=5, le=120)
    partition: int = Field(default=0, ge=0)
    mode: Literal["auto","manual"] = "auto"

    @model_validator(mode="after")
    def valid(self):
        if self.stock < self.count*self.quantity:
            raise ValueError("Tồn kho phải đủ cho mọi đơn")
        if self.mode=="auto" and self.threshold>=self.count:
            raise ValueError("Ngưỡng ACK phải thấp hơn tổng đơn")
        return self


def atomic(path, data):
    tmp = path.with_suffix(".tmp")
    save(tmp,data)
    tmp.replace(path)


def read(path):
    return json.loads(path.read_text(encoding="utf8"))


def recover():
    if lease.exists():
        item = read(lease)
        control.recover_owned(item["broker"],item["receipt"])
        lease.unlink()


def startup():
    if not (cluster.LOCAL or cluster.REMOTE_CLUSTER):
        ready.set()
        return
    try:
        try:
            recover()
        except Exception:
            print("UC03 recovery pending. Check broker receipt.")
        for path in REPORT.glob("HA-*/summary.json"):
            s = read(path)
            if s.get("running") and re.fullmatch("HA-[a-f0-9]{12}",path.parent.name):
                s.update(running=False,ok=False,error="Backend khởi động lại · phiên gián đoạn",ended_at=utc())
                atomic(path,s)
                try:
                    b.fs("stop","--run-id",path.parent.name)
                except HTTPException:
                    pass
    finally:
        ready.set()


def healthy(c):
    scope=c.get("uc03_topics")
    parts=[p for p in c["partitions"] if not scope or p["topic"] in scope]
    return (c.get("control_available",False) and parts and (not scope or set(scope)=={p["topic"] for p in parts})
            and c["active"]==3 and set(cluster.expected)=={1,2,3}
            and set(map(int,c["hosts"]))==set(cluster.expected)
            and all(p.get("minimum")==2 and p["rf"]==3 and p["leader"] in p["isr"]
                    and set(p["replicas"])==set(p["isr"]) for p in parts))


@router.get("/check")
def check():
    c = cluster.current()
    if not ready.is_set():
        raise HTTPException(409,"UC03 đang khởi tạo. Vui lòng kiểm tra lại sau.")
    if lease.exists():
        raise HTTPException(409,"Còn yêu cầu phục hồi broker. Kiểm tra phiên trước và watchdog.")
    if not c.get("control_available"):
        raise HTTPException(409,c.get("control_reason") or "Broker Control chưa sẵn sàng.")
    if not healthy(c):
        raise HTTPException(409,"Kiểm tra 3 broker, Leader, RF=3, ISR=3 và Min ISR=2 của các topic UC03.")
    if not c["groups"] or any(v!="STABLE" for k,v in c["groups"].items() if k!=c.get("streams_group")):
        raise HTTPException(409,"Chờ các Consumer Group ổn định.")
    try:
        if lab.running()!=control.ALL:
            raise RuntimeError()
    except (RuntimeError,subprocess.SubprocessError,OSError):
        raise HTTPException(409,"Kiểm tra Broker Control và container broker.") from None
    return {"status":"READY"}


def criteria(s,a):
    d = s.get("offline_delta",{})
    return dict(leader=s.get("new_leader") is not None, shrink=bool(s.get("shrink")),
                sent=d.get("sent",0)>0, processed=d.get("processed",0)>0,
                target=d.get("target_sent",0)>0, online=bool(s.get("online_at")),
                restored=bool(s.get("restored_at")), missing=a.get("missing")==0,
                duplicate=a.get("duplicate")==0, decisions=a.get("bad_decisions")==[],
                stock=bool(a.get("stock") and a["stock"]==a.get("view") and
                           a["stock"]["stock"]==a.get("expected_stock")))


class Session(Trial):
    def __init__(self,opt,c):
        super().__init__()
        self.opt = opt
        self.product = opt.product+"-"+self.run
        self.key = c["names"]["orders"]+":"+str(opt.partition)
        self.cancel, self.restart = Event(), Event()
        self.request = None
        self.sale = {}
        self.samples = []
        self.delta_samples = []
        self.summary.update(product=self.product,options=opt.model_dump(),target=self.key,
                            started_at=utc(),running=True,stage="prepare",marks={},snapshots={})
        self.persist()

    def persist(self):
        atomic(self.folder/"summary.json",self.summary)

    def phase(self,name,**fields):
        self.summary.update(stage=name,**fields)
        self.event(name,**fields)
        self.persist()

    def mark(self,name):
        self.summary[name+"_at"] = utc()
        self.summary["marks"][name] = round(time.monotonic()-self.started,2)
        self.event(name)
        self.persist()

    def consume(self):
        with (self.folder/"sale.jsonl").open("w",encoding="utf8") as out:
            for sample in cluster.sale_samples(self.worker):
                out.write(json.dumps(sample)+"\n")
                out.flush()
                self.sale = sample

    def sample(self):
        c = cluster.current()
        p = c.get("rows",{}).get(self.key)
        a = self.sale
        point = {k:a.get(k) for k in ("sent","processed","producer_rate","consumer_rate","consumer_lag",
                                      "sampled_at","attempted","pending_orders","unconfirmed","peak_lag")}
        topic_parts = [row for row in c["partitions"] if row["topic"] == self.key.rsplit(":", 1)[0]]
        point.update(elapsed_seconds=round(time.monotonic()-self.started,2),active=c.get("active"),
                     urp=c.get("urp"),
                     topic_urp=sum(len(row["isr"]) < row["rf"] for row in topic_parts) if topic_parts else None,
                     leader=p and p["leader"],isr=len(p["isr"]) if p else None,
                     target_sent=(a["ack_by_partition"].get(str(self.opt.partition),0)
                                  if "ack_by_partition" in a else next((x["sent"] for x in a.get("partitions",[])
                                      if x["partition"]==self.opt.partition),None)))
        self.samples.append(point)
        self.event("sample",phase=self.summary["stage"],point=point)
        return c,p,point

    def drive(self):
        s,o = self.summary,self.opt
        self.phase("sending")
        while not self.cancel.is_set():
            c,p,point = self.sample()
            if self.worker.poll() is not None:
                return
            if self.request is not None or (o.mode=="auto" and (point["sent"] or 0)>=o.threshold):
                if self.sale.get("status")!="RUNNING" or not healthy(c) or not p:
                    raise RuntimeError("Phiên hoặc cluster chưa sẵn sàng để dừng broker")
                node = self.request if self.request is not None else p["leader"]
                s["snapshots"]["before"] = point
                self.phase("stopping",broker=node,old_leader=p["leader"],stop_requested_at=utc())
                begin = time.monotonic()
                if node!=p["leader"]:
                    raise RuntimeError("Broker đã chọn không còn là Leader")
                token=None
                if cluster.REMOTE_CLUSTER:
                    from uuid import uuid4
                    token=uuid4().hex
                    # Persist intent before sending. A lost reply is reconciled by token on the Kafka VM.
                    pending=dict(token=token,cluster=cluster.cluster_id)
                    atomic(lease,dict(run=self.run,broker=node,receipt=pending))
                receipt = control.stop_owned(node,o.partition,token)
                try:
                    atomic(lease,dict(run=self.run,broker=node,receipt=receipt))
                    self.mark("stopped")
                    self.phase("election")
                    until = time.monotonic()+o.hold
                    while time.monotonic()<until and not self.cancel.is_set():
                        c,p,point = self.sample()
                        if p and node not in set(map(int,c["hosts"])):
                            if "offline_observed_at" not in s:
                                self.mark("offline_observed")
                            if p["leader"] is not None and p["leader"]!=s["old_leader"] and "new_leader" not in s:
                                s.update(new_leader=p["leader"],stop_to_observed_switch_s=round(time.monotonic()-begin,3))
                                self.mark("switch")
                            if node not in p["isr"] and len(p["isr"])<p["rf"]:
                                if not s.get("shrink"):
                                    self.mark("shrink")
                                s["shrink"]=True
                                if p["minimum"] and p["leader"] in p["isr"] and len(p["isr"])>=p["minimum"]:
                                    if "during" not in s["snapshots"]:
                                        self.phase("continuity",outage_at=utc())
                                    s["snapshots"]["during"]=point
                                    self.delta_samples.append(point)
                                    s["offline_delta"]=progress(self.delta_samples,s["outage_at"],"target_sent")
                        if self.restart.wait(1):
                            break
                finally:
                    try:
                        self.phase("restarting",start_requested_at=utc())
                    finally:
                        start = time.monotonic()
                        control.recover_owned(node,receipt)
                        lease.unlink(missing_ok=True)
                self.phase("sync",started_broker_at=utc())
                while time.monotonic()-start<120:
                    c,p,point = self.sample()
                    if p and c["observed"]>s["started_broker_at"] and node in set(map(int,c["hosts"])):
                        if "online_at" not in s:
                            self.mark("online")
                        if healthy(c) and s.get("shrink"):
                            s["snapshots"]["after"]=point
                            s["start_to_full_isr_s"]=round(time.monotonic()-start,3)
                            self.mark("restored")
                            self.phase("drain")
                            return
                        if healthy(c) and not s.get("shrink") and time.monotonic()-start>10:
                            return
                    time.sleep(1)
                raise TimeoutError("Chưa xác nhận phục hồi ISR")
            time.sleep(1)

    def execute(self):
        s,o = self.summary,self.opt
        failure = None
        try:
            lab.seed(self.product,o.stock)
            args=b.sale_command("--product",self.product,"--count",str(o.count),
                          "--quantity",str(o.quantity),"--rate",str(o.rate),"--run-id",self.run,
                          "--drain-timeout","180")
            self.worker=subprocess.Popen(args,cwd=b.ROOT,env=b.ENV,stdin=subprocess.PIPE,stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,text=True,encoding="utf8")
            reader=Thread(target=self.consume,daemon=True)
            reader.start()
            try:
                self.drive()
            except Exception as exc:
                failure=type(exc).__name__
                self.cancel.set()
            requested=False
            while self.worker.poll() is None:
                if self.cancel.is_set() and not requested and self.sale:
                    b.fs("stop","--run-id",self.run)
                    requested=True
                self.sample()
                time.sleep(1)
            reader.join(5)
            s["worker_exit"]=self.worker.returncode
            if self.worker.returncode:
                failure=f"Worker thoát với mã {self.worker.returncode}"
            self.sample()
            self.phase("audit")
            a=audit(self.run)
            s["criteria"]=criteria(s,a)
            s["ok"]=bool(not failure and not self.cancel.is_set() and a["ok"] and
                         all(s["criteria"].values()) and healthy(cluster.current()))
            if failure:
                s["error"]=failure
        except Exception as exc:
            s["error"]=type(exc).__name__
        finally:
            try:
                if lease.exists():
                    try:
                        recover()
                    except Exception:
                        s.update(ok=False,error="Chưa xác nhận phục hồi. Kiểm tra biên nhận và watchdog.")
                s.update(running=False,ended_at=utc(),cancelled=self.cancel.is_set(),
                         last_stage=s["stage"],stage="done")
                self.persist()
            finally:
                s["running"]=False
                sale_lock.release()


@router.post("/start",status_code=202)
def start(options: Options):
    global active
    if not sale_lock.acquire(False):
        raise HTTPException(409,"UC02 hoặc UC03 đang chạy")
    try:
        check()
        c=cluster.current()
        if not any(p["topic"]==c.get("names",{}).get("orders") and
                   p["partition"]==options.partition for p in c["partitions"]):
            raise HTTPException(409,"Không tìm thấy partition mục tiêu")
        active=Session(options,c)
        Thread(target=active.execute,daemon=True).start()
        return {"run_id":active.run}
    except Exception:
        sale_lock.release()
        raise


class Recovery(BaseModel):
    broker:int=Field(ge=1,le=3,strict=True)


@router.post("/recover")
def retry_recovery(body:Recovery):
    if not sale_lock.acquire(False):
        raise HTTPException(409,"Phiên chưa kết thúc")
    try:
        if not lease.exists() or read(lease)["broker"]!=body.broker:
            raise HTTPException(409,"Không có quyền khôi phục")
        try:
            recover()
        except Exception:
            raise HTTPException(409,"Chưa xác nhận khôi phục") from None
        return {"status":"RUNNING"}
    finally:
        sale_lock.release()


@router.post("/stop")
def stop():
    if not active or not active.summary["running"]:
        raise HTTPException(409,"Không có phiên đang chạy")
    active.cancel.set()
    active.restart.set()
    return {"status":"STOPPING"}


@router.post("/brokers/{node}/{action}")
def manual(node:int,action:Literal["stop","start"]):
    with guard:
        t=active
        if not t or not t.summary["running"] or t.opt.mode!="manual" or node not in cluster.expected:
            raise HTTPException(409,"Cần phiên thủ công và broker hợp lệ")
        if action=="stop":
            if t.cancel.is_set() or t.request is not None or t.sale.get("status")!="RUNNING" or not healthy(cluster.current()):
                raise HTTPException(409,"Không thể dừng thêm broker")
            if cluster.current().get("rows",{}).get(t.key,{}).get("leader")!=node:
                raise HTTPException(409,"Chọn Leader của partition mục tiêu")
            t.request=node
        elif t.summary.get("broker")==node and t.summary["stage"] in ("stopping","election","continuity"):
            t.restart.set()
        else:
            raise HTTPException(409,"Broker không thuộc sự cố này")
    return {"status":"REQUESTED"}


@router.get("/status")
def status():
    t=active
    if not t:
        return {"running":False}
    return dict(**t.summary,samples=t.samples[-600:] if t.summary["running"] else [],
                sale_status=t.sale.get("status"))


@router.get("/history")
def history():
    rows=[]
    for file in REPORT.glob("HA-*/summary.json"):
        try:
            row=read(file)
            if "started_at" not in row and (file.parent/"audit.json").exists():
                session=read(file.parent/"audit.json")["session"]
                row.update(started_at=session.get("started_at"),ended_at=session.get("ended_at"))
            rows.append(row)
        except (OSError,ValueError):
            continue
    return sorted(rows,key=lambda x:x.get("started_at",""),reverse=True)


@router.get("/result/{rid}")
def result(rid:str,format:Literal["json","csv"]="json",download:bool=False):
    path=REPORT/rid
    if not re.fullmatch("HA-[a-zA-Z0-9-]{1,60}",rid) or not (path/"summary.json").is_file():
        raise HTTPException(404,"Không tìm thấy phiên")
    data=read(path/"summary.json")
    if (path/"audit.json").exists():
        data["audit"]=read(path/"audit.json")
    data["samples"]=[]
    if (path/"events.jsonl").exists():
        for line in (path/"events.jsonl").read_text(encoding="utf8").splitlines():
            try:
                row=json.loads(line)
            except ValueError:
                continue
            if "options" not in data:
                legacy={"stop_requested":"stop_requested","stop_confirmed":"stopped",
                        "switch_observed":"switch","start_returned":"started_broker",
                        "isr_restored":"restored"}
                marker=legacy.get(row.get("event"))
                if marker:
                    data[marker+"_at"]=row["at"]
                    data.setdefault("marks",{})[marker]=row["elapsed"]
            if "point" in row:
                data["samples"].append(row["point"])
            elif row.get("event")=="sample":
                p=row["rows"].get(TARGET,{})
                point=dict(row["sale"],elapsed_seconds=row["elapsed"],
                           active=len(row["brokers"]),leader=p.get("leader"),isr=len(p.get("isr",[])),
                           urp=sum(len(r["isr"])<len(r["replicas"]) for r in row["rows"].values()))
                data["samples"].append(point)
                phase={"warmup":"before","offline":"during","final":"after"}.get(row["phase"])
                if phase:
                    data.setdefault("snapshots",{})[phase]=point
                if row["phase"]=="offline" and p and len(p["isr"])<len(p["replicas"]):
                    data["shrink"]=True
                if "started_broker_at" in data and data.get("broker") in row["brokers"]:
                    data.setdefault("online_at",row["at"])
                    data.setdefault("marks",{}).setdefault("online",row["elapsed"])
    headers={"Content-Disposition":f'attachment; filename="{rid}.{format}"'}
    if "options" not in data and data.get("audit"):
        a=data["audit"]
        session=a["session"]
        data["target"]=TARGET
        for k in ("missing","duplicate"):
            if a.get("order_diff"):
                a[k]=len(set().union(*(d[k] for d in a["order_diff"].values())))
        if "p0_sent" in data.get("offline_delta",{}):
            data["offline_delta"]["target_sent"]=data["offline_delta"]["p0_sent"]
        data["criteria"]=criteria(data,a)
        data.update(started_at=session.get("started_at"),ended_at=session.get("ended_at"),
                    old_leader=data.get("broker"))
    if format=="csv":
        out=io.StringIO()
        writer=csv.writer(out)
        writer.writerow(["field","value"])
        def export(prefix,value):
            if isinstance(value,dict):
                for k,v in value.items():
                    export(prefix+"."+k if prefix else k,v)
            else:
                writer.writerow([prefix,json.dumps(value,ensure_ascii=False)])
        export("",{k:v for k,v in data.items() if k!="samples"})
        if data["samples"]:
            fields=list(data["samples"][0])
            writer.writerow([])
            writer.writerow(fields)
            for point in data["samples"]:
                writer.writerow([point.get(k) for k in fields])
        return Response(out.getvalue(),media_type="text/csv",headers=headers)
    if download:
        return Response(json.dumps(data),media_type="application/json",headers=headers)
    return data
