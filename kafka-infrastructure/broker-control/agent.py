#!/usr/bin/python3 -I
"""Root-owned UC03 helper on the Kafka VM. One bounded JSON object on stdin."""
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time

STATE=Path("/var/lib/nt132-control")
LEASE=STATE/"lease.json"
NODES=(1,2,3)
CLUSTER=PROJECT=None


def run(*argv,timeout=12):
    return subprocess.run(argv,check=True,capture_output=True,text=True,timeout=timeout,
                          stdin=subprocess.DEVNULL,env={"PATH":"/usr/bin:/bin","HOME":"/root"}).stdout.strip()


def docker(*argv,timeout=12):
    return run("/usr/bin/docker",*argv,timeout=timeout)


def check(condition):
    if not condition:
        raise ValueError("Rejected")


def instance(node):
    check(type(node) is int and node in NODES)
    service="broker"+str(node)
    cid=docker("ps","-aq","--no-trunc","--filter","label=com.docker.compose.project="+PROJECT,
               "--filter","label=com.docker.compose.service="+service,
               "--filter","label=com.docker.compose.oneoff=False")
    check(re.fullmatch("[0-9a-f]{64}",cid))
    info=json.loads(docker("inspect",cid))[0]
    cfg=info["Config"]
    env=dict(x.split("=",1) for x in cfg["Env"] if "=" in x)
    check(env["CLUSTER_ID"]==CLUSTER and env["KAFKA_NODE_ID"]==str(node))
    state=info["State"]
    return dict(cid=cid,status=state["Status"],finished=state["FinishedAt"])


def running():
    return ["broker"+str(i) for i in NODES if instance(i)["status"]=="running"]


def cli(cid,tool,*args):
    return docker("exec",cid,"/opt/kafka/bin/kafka-"+tool+".sh","--bootstrap-server",
                  "broker1:19092,broker2:19092,broker3:19092",*args,timeout=25)


def quorum(cid):
    result=cli(cid,"metadata-quorum","describe","--status")
    check(re.search(r"ClusterId:\s*"+re.escape(CLUSTER)+r"\s",result)
          and re.search(r"LeaderId:\s*[123]\s",result))
    return result


def safe_leader(output,node,partition):
    expected={"orders.created":2,"inventory.results":2,"inventory.updated":2,"payments.results":2,
              "nt132_inventory.public.products":1,"nt132_inventory.public.reservations":1}
    seen=set()
    for line in output.splitlines():
        fields=dict(re.findall(r"(Topic|Partition|Leader|Replicas|Isr):\s*([^\s]+)",line))
        t=fields.get("Topic")
        if t not in expected or "Partition" not in fields:
            continue
        p=int(fields["Partition"])
        check(sorted(fields["Isr"].split(","))==sorted(fields["Replicas"].split(","))==["1","2","3"])
        check(int(fields["Leader"]) in NODES)
        if (t,p)==("orders.created",partition):
            check(int(fields["Leader"])==node)
        seen.add((t,p))
    check(seen=={(t,p) for t,count in expected.items() for p in range(count)}
          and ("orders.created",partition) in seen)


def save(data):
    temp=LEASE.with_suffix(".tmp")
    with temp.open("w") as stream:
        json.dump(data,stream)
        stream.flush()
        os.fsync(stream.fileno())
    temp.replace(LEASE)


def restore(node,token):
    if not LEASE.exists():
        check(instance(node)["status"]=="running")
        return "running"
    item=json.loads(LEASE.read_text())
    check((item["cluster"],item["node"],item["token"])==(CLUSTER,node,token))
    actual=instance(node)
    check(actual["cid"]==item["cid"])
    if actual["status"]!="running":
        check(actual["status"]=="exited" and actual==item.get("receipt"))
        docker("start",actual["cid"],timeout=60)
        check(instance(node)["status"]=="running")
    LEASE.unlink()
    return "running"


def dispatch(data):
    action=data["action"]
    check(data["cluster"]==CLUSTER)
    keys={"status":set(),"quorum":set(),"instance":{"node"},
          "stop":{"node","token","partition"},"recover":{"node","token"}}
    check(set(data)==keys[action]|{"action","cluster"})
    if action=="status":
        run("/usr/bin/systemctl","is-active","--quiet","nt132-recover.timer")
        return running()
    if action=="quorum":
        return quorum(next(s["cid"] for s in map(instance,NODES) if s["status"]=="running"))
    node=data["node"]
    check(type(node) is int and node in NODES)
    if action=="instance":
        return instance(node)
    token=data["token"]
    check(re.fullmatch("[a-f0-9]{32}",token))
    if action=="recover":
        return restore(node,token)
    p=data["partition"]
    check(type(p) is int and p in (0,1))
    run("/usr/bin/systemctl","is-active","--quiet","nt132-recover.timer")
    check(not LEASE.exists() and len(running())==3)
    before=instance(node)
    cid=before["cid"]
    quorum(cid)
    safe_leader(cli(cid,"topics","--describe"),node,p)
    check(len(running())==3 and instance(node)==before and before["status"]=="running")
    item=dict(cluster=CLUSTER,node=node,token=token,cid=cid,deadline=time.time()+240)
    save(item)
    docker("stop","-t","40",cid,timeout=60)
    after=instance(node)
    check(after["cid"]==cid and after["status"]=="exited" and after["finished"]!=before["finished"])
    save(dict(item,receipt=after))
    return dict(after,cluster=CLUSTER,token=token)


def main():
    import fcntl
    global PROJECT,CLUSTER
    os.umask(0o077)
    PROJECT,CLUSTER=Path("/etc/nt132-control").read_text().split()
    check(PROJECT in ("nt132-cluster-distributed","nt132-cluster-azure"))
    check(re.fullmatch("[a-zA-Z0-9_-]{22}",CLUSTER))
    signal.signal(signal.SIGHUP,signal.SIG_IGN)
    watch=sys.argv[1:]==["--watch"]
    if not watch:
        signal.alarm(5)
        data=json.loads(sys.stdin.buffer.readline(1024))
        signal.alarm(0)
    with (STATE/"lock").open("a") as lock:
        if watch or data.get("action") in ("stop","recover"):
            fcntl.flock(lock,fcntl.LOCK_EX)
        if watch:
            if LEASE.exists():
                item=json.loads(LEASE.read_text())
                if time.time()>=item["deadline"]:
                    restore(item["node"],item["token"])
            return
        result=dispatch(data)
    print(json.dumps(dict(cluster=CLUSTER,result=result)))


if __name__=="__main__":
    try:
        main()
    except Exception:
        sys.exit("Broker Control refused or unavailable")
