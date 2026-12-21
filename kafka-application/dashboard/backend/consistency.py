"""Shared observer. Kafka Streams is the sole source of discrepancy decisions."""
from collections import deque
import json
import subprocess
import time
from threading import Lock
from . import bridge as b, cluster

enabled="docker-compose.streams.yml" in b.DC
lock=Lock()
snapshot={}
last=0
offsets={}
states={}
recent=deque(maxlen=250)
cdc=deque(maxlen=300)
alerts=deque(maxlen=2000)


def ingest(data):
    global snapshot,last
    with lock:
        for r in data.pop("records"):
            key=(r["topic"],r["partition"])
            if offsets.get(key,-1)>=r["offset"]:
                continue
            offsets[key]=r["offset"]
            if r["kind"]=="consistency":
                if r["value"] is None:
                    states.pop(r["product_id"],None)
                else:
                    states[r["product_id"]]=r["value"]
                recent.append(r)
            elif r["kind"]=="alerts":
                alerts.append(r)
            else:
                cdc.append(r)
        cluster.stream_quorum=dict(id=(data.get("streams") or {}).get("controller"),at=time.monotonic())
        snapshot=data
        last=time.monotonic()


def current(detail=True):
    with lock:
        data=snapshot.copy() if time.monotonic()-last<12 else {}
        if detail:
            data.update(consistency=states.copy(),cdc=list(cdc)[-100:],alerts=list(alerts)[-100:],
                        recent=list(recent)[-120:],resolved=sum(1 for r in alerts if (r["value"] or {}).get("status")=="RESOLVED"))
        else:
            data.pop("inventory",None)
            data.pop("stock_view",None)
    kafka=cluster.current()
    services={r["name"]:r["state"] for r in cluster.services or []}
    groups=kafka.get("groups",{})
    def service(name):
        return {"running":"RUNNING","exited":"STOPPED","paused":"PAUSED","restarting":"RESTARTING",
                "dead":"FAILED"}.get(services.get(name+"-1"),"UNKNOWN")
    connectors=[data.get(k,{}) for k in ("source","target")]
    streams=data.get("streams") or {}
    trusted=(data.get("caught_up") and data.get("connect")=="RUNNING" and streams.get("ready") and
             all(s.get("state")==s.get("task")=="RUNNING" for s in connectors)
             and kafka["status"] in ("ONLINE","DEGRADED")
             and groups.get(kafka.get("streams_group"))=="STABLE")
    data.update(enabled=enabled,cluster=kafka["status"],adapter=service("cdc-adapter"),
                consumer=service("stock-view"),fresh=bool(trusted),streams=streams,
                output=[p for p in kafka["partitions"] if p["topic"] in
                        [kafka["names"][k] for k in ("consistency","alerts") if k in kafka["names"]]])
    return data


def monitor():
    if not enabled:
        return
    code=(b.ROOT/"monitoring/consistency_monitor.py").read_text(encoding="utf8")
    args=b.TOOLS+["--entrypoint","python","uc02","-Bu","-c",code]
    while not cluster.stop.is_set():
        try:
            with subprocess.Popen(args,cwd=b.ROOT,env=b.ENV,stdin=subprocess.PIPE,stdout=subprocess.PIPE,
                                  stderr=subprocess.DEVNULL,text=True,encoding="utf8") as proc:
                while not cluster.stop.is_set():
                    proc.stdin.write("\n")
                    proc.stdin.flush()
                    line=proc.stdout.readline()
                    if not line:
                        break
                    ingest(json.loads(line))
                    cluster.stop.wait(.6)
        except (OSError,ValueError):
            pass
        cluster.stop.wait(10)
