"""One metadata stream and one slower quorum probe per dashboard process."""
from collections import deque
from datetime import datetime, timezone
import itertools
import json
import logging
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
sequence = itertools.count(time.time_ns() // 1_000_000)
logger = logging.getLogger(__name__)
replay_groups = deque(maxlen=4)
replay_lock = threading.Lock()
interval = 1.0
connected = False
last_sample = None
presentation = {}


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
        expected.update({int(name.removeprefix("broker")): name for name in control.ALL})
        cluster_id=lab.option("KAFKA_CLUSTER_ID")
    elif "broker" in app:
        expected[int(app["broker"]["environment"]["KAFKA_NODE_ID"])] = "broker"
    settings = dict(prefix=env["CDC_TOPIC_PREFIX"], group=env["GROUP_CDC_ADAPTER"], bootstrap=bootstrap)
    if "inventory-streams" in app:
        streams=app["inventory-streams"]["environment"]
        settings.update(view=streams["STOCK_VIEW_CDC_TOPIC_PREFIX"]+".levels",
                        consistency=streams["TOPIC_CONSISTENCY"], alerts=streams["TOPIC_DISCREPANCIES"],
                        streams=streams["STREAMS_APPLICATION_ID"])
    return json.dumps(settings)


def record(kind, key, description, at=None):
    events.appendleft(dict(at=at or utc(), kind=kind, target=key, detail=description))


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
    global previous, snapshot, last, connected, last_sample
    now = data.get("sampled_at") or utc()
    hosts = {int(i): h for i,h in data["hosts"].items()}
    rows = data["rows"]
    controller = quorum.get("controller")
    if REMOTE_CLUSTER and not controller:
        controller=stream_quorum.get("id") if time.monotonic()-stream_quorum.get("at",0)<12 else None
    verified=bool(cluster_id and cluster_id==data.get("cluster_id"))
    reason=control_reason(verified)
    allowed=not reason
    prior = previous if previous and previous.get("cluster_id")==data.get("cluster_id") else None
    if previous and prior is None:
        events.clear()
    if prior:
        for i in hosts.keys() ^ previous["hosts"].keys():
            up = i in hosts
            record("BROKER_ONLINE" if up else "BROKER_OFFLINE", f"B{i}",
                   "Có trong metadata" if up else "Rời danh sách broker", now)
        for key, field, old, new in changes(previous, data):
            desc = f"{old} → {new}"
            if field == "leader":
                record("LEADER_CHANGED",key,desc,now)
                rows[key]["leader_before"] = old
            else:
                if set(old)-set(new):
                    record("ISR_SHRINK",key,desc,now)
                if set(new)-set(old):
                    record("ISR_EXPAND",key,desc,now)
                    for i in set(new)-set(old):
                        record("REPLICA_RECOVERED",key,f"B{i} trở lại ISR",now)
        if controller is not None and previous["controller"] not in (controller,None):
            record("CONTROLLER_CHANGED","KRaft",f"{previous['controller']} → {controller}",now)
        for key, row in rows.items():
            if "leader_before" not in row and "leader_before" in prior["rows"].get(key, {}):
                row["leader_before"] = prior["rows"][key]["leader_before"]
    previous = dict(rows=rows,hosts=hosts,cluster_id=data.get("cluster_id"),
                    controller=controller if controller is not None else (prior or {}).get("controller"))
    brokers = []
    replica_ids = {i for p in rows.values() for i in p["replicas"]}
    for i in sorted(expected.keys() | hosts.keys() | replica_ids):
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
    snapshot = dict(data, snapshot_id=next(sequence), sampled_at=now, sample_interval_seconds=interval,
                    status=status, brokers=brokers, partitions=parts, events=list(events),
                    active=len(hosts), expected=len(brokers), urp=urp, offline=offline,
                    controller=controller, observed=now, local=LOCAL and verified,
                    target=lab.TARGET,control_available=allowed,control_reason=reason)
    last = time.monotonic()
    last_sample = snapshot
    connected = True


def unavailable():
    global snapshot, connected
    if connected or not events:
        record("METADATA_UNAVAILABLE","Kafka","Chưa đọc được metadata")
    connected = False
    snapshot = dict(status="UNKNOWN", brokers=[dict(id=i,host=h,status="UNKNOWN",
                    container=containers.get(h)) for i,h in expected.copy().items()],
                    expected=len(expected), partitions=[], events=list(events),control_available=False,
                    control_reason="Chưa nhận được metadata Kafka.")


def current():
    if snapshot.get("observed") and time.monotonic()-last > stale_after():
        return dict(status="UNKNOWN", brokers=[], partitions=[], events=list(events), control_available=False,
                    control_reason="Metadata Kafka đã quá hạn.")
    if snapshot.get("control_available") and (datetime.now(timezone.utc) -
            datetime.fromisoformat(snapshot["sampled_at"])).total_seconds() > 9:
        return dict(snapshot, control_available=False, control_reason="Metadata quá hạn để điều khiển broker.")
    return snapshot


def stale_after():
    return max(5, 3 * interval)


def live():
    return dict(snapshot=last_sample, connected=connected, stale_after_seconds=stale_after(), **presentation)


def watch_replay(group):
    with replay_lock:
        if group in replay_groups:
            replay_groups.remove(group)
        replay_groups.append(group)


def monitor():
    global interval
    presentation.update(kafbat_url=lab.option("KAFBAT_UI_URL", "http://localhost:8080"),
                        kafbat_cluster=lab.option("KAFBAT_CLUSTER_NAME", "nt132-cluster-local" if LOCAL else "nt132-kafka"))
    try:
        interval = float(lab.option("KAFKA_MONITOR_INTERVAL_SECONDS", "1"))
        if not 0.25 <= interval <= 60:
            raise ValueError()
    except ValueError:
        logger.warning("Invalid KAFKA_MONITOR_INTERVAL_SECONDS, using 1 second")
        interval = 1.0
    while not stop.is_set():
        try:
            settings = configure()
            active = b.call(b.DC+["ps","--status","running","--services"],timeout=10).split()
            service = next(s for s in ("inventory","payment","stock-view","notification") if s in active)
            args = b.DC+["exec","-T",service,"python","-Bu","-m","monitoring.stream",settings]
            with subprocess.Popen(args,cwd=b.ROOT,env=b.ENV,stdin=subprocess.PIPE,stdout=subprocess.PIPE,
                                  stderr=subprocess.DEVNULL,text=True,encoding="utf8") as proc:
                try:
                    while not stop.is_set():
                        started = time.monotonic()
                        with replay_lock:
                            groups = list(replay_groups)
                        proc.stdin.write(json.dumps(groups)+"\n")
                        proc.stdin.flush()
                        line = proc.stdout.readline()
                        if not line:
                            break
                        data = json.loads(line)
                        if "error" in data:
                            unavailable()
                        else:
                            update(data)
                        stop.wait(max(0, interval - (time.monotonic() - started)))
                finally:
                    proc.terminate()
        except Exception as error:
            logger.debug("Kafka monitor unavailable: %s", type(error).__name__)
        unavailable()
        stop.wait(3)


def sale_samples(proc):
    """Supply the worker with cached Kafka observations over its existing Compose job."""
    for line in proc.stdout:
        if not line.startswith("{"):
            continue
        message = json.loads(line)
        if message.get("request") != "kafka_snapshot":
            yield message
            continue
        data = current()
        group = data.get("group_offsets", {}).get(data.get("group_ids", {}).get("inventory"), {})
        orders = data.get("names", {}).get("orders")
        sample = dict(snapshot_id=data.get("snapshot_id"), sampled_at=data.get("sampled_at"),
                      state=group.get("state"), topic=orders, consumer_lag=group.get("topic_lag", {}).get(orders),
                      partitions=[r for r in group.get("partitions", []) if r["topic"] == orders])
        try:
            proc.stdin.write(json.dumps(sample)+"\n")
            proc.stdin.flush()
        except (OSError, ValueError):
            # An interrupted worker can close stdin before writing its final result.
            continue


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
