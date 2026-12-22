"""One metadata stream and one slower quorum probe per dashboard process."""
from collections import deque
from datetime import datetime, timezone
import json
import re
import subprocess
import threading
import time

from monitoring import cluster_monitor as lab
from monitoring.replication_monitor import changes
from . import bridge as b

from demo import uc03_control as control
LOCAL = lab.TARGET=="local-cluster"
REMOTE_CLUSTER=lab.TARGET in ("distributed","azure")
control_ok=False
stream_quorum={}
expected = {}
containers = {}
cluster_id = None
quorum = {}
bootstrap = None
events = deque(maxlen=160)
snapshot = {"status": "UNKNOWN", "brokers": [], "partitions": [], "events": []}
previous = None
last = 0
stop = threading.Event()
services = None


def utc():
    return datetime.now(timezone.utc).isoformat()


def configure():
    global cluster_id, bootstrap
    app = json.loads(b.call(b.DC+["config","--format","json"],timeout=12))["services"]
    env = app["cdc-adapter"]["environment"]
    bootstrap = app["inventory"]["environment"]["KAFKA_BOOTSTRAP_SERVERS"]
    if LOCAL:
        nodes = json.loads(b.call(lab.KAFKA+["config","--format","json"],timeout=12))["services"]
        for service, node in nodes.items():
            data = node["environment"]
            expected[int(data["KAFKA_NODE_ID"])] = service
            cluster_id = data["CLUSTER_ID"]
    elif REMOTE_CLUSTER:
        expected.update({i:"broker"+str(i) for i in (1,2,3)})
        cluster_id=lab.option("KAFKA_CLUSTER_ID")
    elif "broker" in app:
        expected[int(app["broker"]["environment"]["KAFKA_NODE_ID"])] = "broker"
    settings = dict(prefix=env["CDC_TOPIC_PREFIX"], group=env["GROUP_CDC_ADAPTER"])
    if "inventory-streams" in app:
        streams=app["inventory-streams"]["environment"]
        settings.update(view=streams["STOCK_VIEW_CDC_TOPIC_PREFIX"]+".levels",
                        consistency=streams["TOPIC_CONSISTENCY"], alerts=streams["TOPIC_DISCREPANCIES"],
                        streams=streams["STREAMS_APPLICATION_ID"])
    return json.dumps(settings)


def record(kind, key, description):
    events.appendleft(dict(at=utc(), kind=kind, target=key, detail=description))


def control_reason(verified):
    if not verified:
        return "Cluster ID chưa được xác minh."
    if LOCAL and control.controller is not None:
        return ""
    if not REMOTE_CLUSTER:
        return "UC03 cần cụm ba broker và chế độ điều khiển phù hợp."
    if control.controller is None:
        if lab.option("BROKER_CONTROL_MODE") != "ssh":
            return "Chỉ quan sát. Cần cài Broker Control trên VM Kafka và bật SSH giới hạn trên VM Application."
        return "Cấu hình SSH của Broker Control chưa hợp lệ. Kiểm tra máy đích, Cluster ID và đường dẫn khóa."
    if not control_ok:
        return "Chưa xác minh được Broker Control. Kiểm tra SSH giữa hai VM, agent và quorum Kafka."
    return ""


def update(data):
    global previous, snapshot, last
    now = utc()
    hosts = {int(i): h for i,h in data["hosts"].items()}
    rows = data["rows"]
    controller = quorum.get("controller")
    if REMOTE_CLUSTER and not controller:
        controller=stream_quorum.get("id") if time.monotonic()-stream_quorum.get("at",0)<12 else None
    verified=bool(cluster_id and cluster_id==data.get("cluster_id"))
    reason=control_reason(verified)
    allowed=not reason
    if previous:
        for i in hosts.keys() ^ previous["hosts"].keys():
            up = i in hosts
            record("BROKER_ONLINE" if up else "BROKER_OFFLINE", f"B{i}",
                   "Có trong metadata" if up else "Rời danh sách broker")
        for key, field, old, new in changes(previous, data):
            desc = f"{old} → {new}"
            if field == "leader":
                record("LEADER_CHANGED",key,desc)
            else:
                if set(old)-set(new):
                    record("ISR_SHRINK",key,desc)
                if set(new)-set(old):
                    record("ISR_EXPAND",key,desc)
                    for i in set(new)-set(old):
                        record("REPLICA_RECOVERED",key,f"B{i} trở lại ISR")
        if controller is not None and previous["controller"] not in (controller,None):
            record("CONTROLLER_CHANGED","KRaft",f"{previous['controller']} → {controller}")
    previous = dict(rows=rows,hosts=hosts,controller=controller if controller is not None else
                    (previous or {}).get("controller"))
    brokers = []
    for i in sorted(expected.keys() | hosts.keys()):
        held = [p for p in rows.values() if i in p["replicas"]]
        out = sum(i not in p["isr"] for p in held)
        leaders = sum(p["leader"] == i for p in held)
        status = "OFFLINE" if i not in hosts else "DEGRADED" if out else "ONLINE"
        brokers.append(dict(id=i, host=hosts.get(i,expected.get(i)), status=status,
                            container=containers.get(expected.get(i)), leaders=leaders,
                            followers=len(held)-leaders, replicas=len(held), out=out))
    for p in rows.values():
        n = len(p["isr"])
        p["status"] = ("OFFLINE" if p["leader"] is None else
                       "CRITICAL" if p["minimum"] and n < p["minimum"] else
                       "DEGRADED" if n < p["rf"] else
                       "UNKNOWN" if p["minimum"] is None else "ONLINE")
    parts = list(rows.values())
    urp = sum(len(p["isr"]) < p["rf"] for p in parts)
    offline = sum(p["leader"] is None for p in parts)
    status = ("CRITICAL" if offline or any(p["status"]=="CRITICAL" for p in parts) else
              "UNKNOWN" if data["missing"] or any(p["minimum"] is None for p in parts) else
              "DEGRADED" if urp or len(hosts)<len(expected) else "ONLINE")
    snapshot = dict(data, status=status, brokers=brokers, partitions=parts, events=list(events),
                    active=len(hosts), expected=len(expected), urp=urp, offline=offline,
                    controller=controller, observed=now, local=LOCAL and verified,
                    target=lab.TARGET,control_available=allowed,control_reason=reason)
    last = time.monotonic()


def unavailable():
    global snapshot
    if snapshot.get("observed") or not events:
        record("METADATA_UNAVAILABLE","Kafka","Chưa đọc được metadata")
    snapshot = dict(status="UNKNOWN", brokers=[dict(id=i,host=h,status="UNKNOWN",
                    container=containers.get(h)) for i,h in expected.copy().items()],
                    expected=len(expected), partitions=[], events=list(events),control_available=False,
                    control_reason="Chưa nhận được metadata Kafka.")


def current():
    if snapshot.get("observed") and time.monotonic()-last > 9:
        unavailable()
    return snapshot


def monitor():
    code = (b.ROOT/"monitoring/stream.py").read_text(encoding="utf8")
    while not stop.is_set():
        try:
            settings = configure()
            active = b.call(b.DC+["ps","--status","running","--services"],timeout=10).split()
            service = next(s for s in ("inventory","payment","stock-view","notification") if s in active)
            args = b.DC+["exec","-T",service,"python","-Bu","-c",code,settings]
            with subprocess.Popen(args,cwd=b.ROOT,env=b.ENV,stdin=subprocess.PIPE,stdout=subprocess.PIPE,
                                  stderr=subprocess.DEVNULL,text=True,encoding="utf8") as proc:
                try:
                    while not stop.is_set():
                        proc.stdin.write("\n")
                        proc.stdin.flush()
                        line = proc.stdout.readline()
                        if not line:
                            break
                        data = json.loads(line)
                        if "error" in data:
                            unavailable()
                        else:
                            update(data)
                        stop.wait(1.25)
                finally:
                    proc.terminate()
        except Exception:
            pass
        unavailable()
        stop.wait(3)


def poll_services():
    global services, containers
    while not stop.is_set():
        try:
            services = b.services()
        except Exception:
            services = None
        try:
            if LOCAL or not b.REMOTE:
                dc = lab.KAFKA if LOCAL else b.DC
                lines = b.call(dc+["ps","-a","--format","json"],timeout=18)
                containers = {r["Service"]: r["State"] for r in map(json.loads,lines.splitlines())}
        except Exception:
            containers = {}
        stop.wait(3)


def poll_quorum():
    global quorum, control_ok, containers
    while not stop.is_set():
        try:
            if REMOTE_CLUSTER:
                if not control.controller:
                    return
                nodes=control.controller.running()
                raw=control.controller.quorum()
                observed_id=re.search(r"ClusterId:\s*(\S+)",raw)[1]
                leader=int(re.search(r"LeaderId:\s*(\d+)",raw)[1])
                if observed_id!=cluster_id or leader not in (1,2,3):
                    raise ValueError()
                quorum=dict(controller=leader,observed=utc(),cluster=observed_id)
                containers={n:"running" for n in nodes}
                control_ok=True
                stop.wait(10)
                continue
            if not bootstrap or not containers:
                stop.wait(1)
                continue
            dc = lab.KAFKA if LOCAL else b.DC
            service = next(name for name in expected.copy().values() if containers.get(name)=="running")
            raw = b.call(dc+["exec","-T",service,"/opt/kafka/bin/kafka-metadata-quorum.sh",
                             "--bootstrap-server",bootstrap,"describe","--status"],timeout=20)
            quorum = dict(controller=int(re.search(r"LeaderId:\s*(\d+)",raw)[1]), observed=utc())
        except Exception:
            quorum = {}
            control_ok=False
            if REMOTE_CLUSTER:
                containers={}
        stop.wait(6)
