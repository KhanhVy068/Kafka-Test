"""Local controlled failover for UC03. No shell or Docker socket in containers."""
from datetime import datetime, timezone
from uuid import uuid4
import argparse,json,re,subprocess,time
from monitoring import cluster_monitor as lab
from monitoring.partition_monitor import TARGET,healthy,switched,show
from monitoring.replication_monitor import changes,progress
from demo import uc03_control as control

REPORT=lab.REPORTS/"uc03"
def utc():
    return datetime.now(timezone.utc).isoformat()

def save(path,data):
    path.write_text(json.dumps(data,ensure_ascii=False,indent=2),encoding="utf8")

def audit(run):
    if not re.fullmatch("[A-Za-z0-9-]{1,64}",run): raise ValueError("Invalid run ID")
    code=(lab.ROOT/"demo"/"uc03_audit.py").read_text(encoding="utf8")
    raw=lab.cmd(lab.APP+["run","--rm","--no-deps","-T","--entrypoint","python","uc02","-B","-",run],code,90)
    result=json.loads(raw.splitlines()[-1])
    folder=REPORT/run
    folder.mkdir(parents=True,exist_ok=True)
    save(folder/"audit.json",result)
    s=result["session"]
    print("Audit",result["ok"],"status",s["status"],"sent",s["sent"],"processed",s["processed"],
          "peak_lag",s["peak_lag"],"stock",result["stock"],"->",folder/"audit.json")
    return result

def check():
    if lab.running()!=control.ALL: raise RuntimeError("Need broker1, broker2, broker3 running")
    print(lab.quorum())
    s=lab.probe()
    show(s)
    if not healthy(s): raise RuntimeError("Need 10 healthy partitions with RF3 and ISR3")
    return s

class Trial:
    def __init__(self):
        self.run="HA-"+uuid4().hex[:12]
        self.product="P-"+self.run
        self.folder=REPORT/self.run
        self.folder.mkdir(parents=True)
        self.summary=dict(run_id=self.run,product=self.product,ok=False)
        self.prev=None
        self.worker=None
        self.started=time.monotonic()
        print("Run ID:",self.run,"Report:",self.folder,flush=True)

    def event(self,kind,**data):
        row=dict(at=utc(),elapsed=round(time.monotonic()-self.started,3),event=kind,**data)
        with (self.folder/"events.jsonl").open("a",encoding="utf8") as f:
            f.write(json.dumps(row,ensure_ascii=False)+"\n")
        if kind!="sample": print(row,flush=True)

    def read(self,phase):
        s=lab.probe(self.run)
        p=s["rows"][TARGET]
        if self.prev:
            diff=changes(self.prev,s)
            if diff: self.event("partition_changes",changes=diff)
        self.prev=s
        self.event("sample",phase=phase,**s)
        a=s["sale"]
        print(phase,"P0 Leader",p["leader"],"ISR",p["isr"],"sent",a.get("sent"),
              "processed",a.get("processed"),"lag",a.get("consumer_lag"),flush=True)
        return s

    def wait(self,phase,condition,limit):
        end=time.monotonic()+limit
        while time.monotonic()<end:
            try:
                s=self.read(phase)
            except (subprocess.SubprocessError,KeyError,ValueError,IndexError) as exc:
                self.event("probe_error",detail=str(exc))
            else:
                if condition(s): return s
            if phase=="warmup" and self.worker.poll() is not None:
                raise RuntimeError("Worker exited early. Inspect sale.jsonl")
            time.sleep(1.5)
        raise TimeoutError("Timeout during "+phase)

    def exercise(self,hold):
        before=self.wait("warmup",lambda s: (s["sale"].get("sent") or 0)>=100 and
                         (s["sale"].get("processed") or 0)>0,70)
        if not healthy(before) or before["sale"]["status"]!="RUNNING" or before["sale"]["sent"]>450:
            raise RuntimeError("Cluster or traffic not ready. No broker stopped.")
        node=before["rows"][TARGET]["leader"]
        self.summary["broker"]=node
        self.event("stop_requested",broker=node)
        t0=time.monotonic()
        try:
            control.stop(node)
            self.event("stop_confirmed",broker=node)
            first=self.wait("failover",lambda s: switched(s,node),30)
            new=first["rows"][TARGET]["leader"]
            self.summary.update(new_leader=new,stop_to_observed_switch_s=round(time.monotonic()-t0,3))
            self.event("switch_observed",leader=new)
            samples=[]
            end=time.monotonic()+hold
            while time.monotonic()<end:
                time.sleep(1.5)
                s=self.read("offline")
                if not switched(s,node): raise RuntimeError("Unexpected leader or ISR during outage")
                samples.append(s["sale"])
            if lab.running()!=control.ALL-{control.name(node)}:
                raise RuntimeError("Container state changed during outage")
            delta=progress(samples,first["observed"])
            self.summary["offline_delta"]=delta
            self.event("offline_progress",delta=delta)
        finally:
            # Attempt recovery even if a probe or an interrupt failed after stop.
            t1=time.monotonic()
            control.start(node)
            self.event("start_returned",broker=node)
        self.wait("recovery",healthy,120)
        self.summary["start_to_full_isr_s"]=round(time.monotonic()-t1,3)
        self.event("isr_restored")
        self.worker.wait(timeout=360)
        if self.worker.returncode: raise RuntimeError("UC02 worker failed. Inspect sale.jsonl")
        result=audit(self.run)
        final=self.read("final")
        self.summary["audit_ok"]=result["ok"]
        self.summary["ok"]=bool(delta and all(n>0 for n in delta.values()) and
                                result["ok"] and healthy(final) and lab.running()==control.ALL)

    def execute(self,hold):
        try:
            self.prev=check()
            self.event("baseline",snapshot=self.prev)
            lab.seed(self.product,2000)
            args=lab.APP+["run","--rm","--no-deps","-T","uc02","start","--product",self.product,
                          "--count","1000","--quantity","1","--rate","10","--run-id",self.run,
                          "--drain-timeout","180"]
            with (self.folder/"sale.jsonl").open("wb") as out:
                self.worker=subprocess.Popen(args,cwd=lab.ROOT,env=lab.ENV,stdout=out)
                self.exercise(hold)
        except BaseException as exc:
            self.summary["error"]=str(exc) or type(exc).__name__
            if self.worker and self.worker.poll() is None:
                try:
                    lab.cmd(lab.APP+["run","--rm","--no-deps","-T","uc02","stop","--run-id",self.run],timeout=25)
                except Exception as err: print("Check worker manually:",err)
            raise
        finally:
            save(self.folder/"summary.json",self.summary)
            print(json.dumps(self.summary,indent=2))
        return self.summary["ok"]

def main():
    parser=argparse.ArgumentParser()
    sub=parser.add_subparsers(dest="action",required=True)
    sub.add_parser("check")
    sub.add_parser("status")
    sub.add_parser("audit").add_argument("run_id")
    recovery=sub.add_parser("restore")
    recovery.add_argument("broker",type=int,choices=(1,2,3))
    run=sub.add_parser("run")
    run.add_argument("--hold",type=int,choices=range(20,41),default=25,metavar="20..40")
    args=parser.parse_args()
    if args.action=="status": show(lab.probe())
    elif args.action=="check": check()
    elif args.action=="audit": return int(not audit(args.run_id)["ok"])
    else:
        from scripts.uc01_consistency import check_project, request
        check_project()
        if args.action=="restore":
            state=request("uc03/status")
            if state.get("running") and state.get("broker")==args.broker:
                request("uc03/stop",{})
            else:
                request("uc03/recover",{"broker":args.broker})
        else:
            result=request("uc03/start",{"hold":args.hold})
            print(result)
            while True:
                state=request("uc03/status")
                if state.get("run_id")!=result["run_id"]:
                    raise RuntimeError("Session changed")
                if not state["running"]:
                    return int(not state["ok"])
                time.sleep(2)
    return 0
