"""Run inside the existing uc02 tools profile, before launching Streams."""
import json
import os
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic

env = os.environ
prefix = env["STOCK_VIEW_CDC_TOPIC_PREFIX"]
rf = int(env["STREAMS_REPLICATION_FACTOR"])
minimum = env["STREAMS_MIN_ISR"]
partitions = int(env["STREAMS_PARTITIONS"])
topics = {
    prefix+".levels": (1, "delete", "-1"),
    env["TOPIC_CONSISTENCY"]: (partitions, "compact", None),
    env["TOPIC_DISCREPANCIES"]: (partitions, "delete", env["DISCREPANCY_RETENTION_MS"]),
}
base = "http://connect:8083/connectors/"


def ensure_topics(create):
    admin = AdminClient({"bootstrap.servers": env["STREAMS_BOOTSTRAP_SERVERS"]})
    existing = admin.list_topics(timeout=10).topics
    configs = {}
    for topic, (n, policy, retention) in topics.items():
        cfg = {"cleanup.policy": policy, "min.insync.replicas": minimum}
        if retention:
            cfg.update({"retention.ms":retention, "retention.bytes":"-1"})
        configs[topic] = cfg
        if create and topic not in existing:
            admin.create_topics([NewTopic(topic, n, rf, config=cfg)])[topic].result(30)
    for _ in range(30):
        meta = admin.list_topics(timeout=8).topics
        if all(t in meta and len(meta[t].partitions)==n and
               all(p.leader in p.isrs and len(p.isrs)==len(p.replicas)==rf
                   for p in meta[t].partitions.values()) for t,(n,_,_) in topics.items()):
            break
        time.sleep(1)
    else:
        raise RuntimeError("Missing UC01 topic or incorrect partitions/RF/ISR")
    for resource, future in admin.describe_configs([ConfigResource("topic",t) for t in topics]).items():
        cfg = future.result(15)
        for k,v in configs[resource.name].items():
            if cfg[k].value!=v:
                raise RuntimeError(f"Unexpected {resource.name} {k}")
        print(resource.name,"full ISR, config OK")


def ensure_connector(config):
    name = "nt132-stock-view"
    config.update({"transforms.rename.replacement":prefix+".levels","slot.name":env["STOCK_VIEW_CDC_SLOT"],
                   "publication.name":env["STOCK_VIEW_CDC_PUBLICATION"]})
    url = base+name+"/config"
    try:
        with urlopen(url, timeout=10) as response:
            current=json.load(response)
    except HTTPError as exc:
        if exc.code!=404:
            raise
        current={}
    if any(current.get(k)!=v for k,v in config.items()):
        with urlopen(Request(url,json.dumps(config).encode(),{"Content-Type":"application/json"},
                             method="PUT"),timeout=40) as response:
            response.read()


def verify():
    for _ in range(60):
        try:
            for name in ("nt132-inventory","nt132-stock-view"):
                with urlopen(base+name+"/status",timeout=5) as response:
                    data=json.load(response)
                if data["connector"]["state"]!="RUNNING" or [(t["id"],t["state"]) for t in data["tasks"]]!=[(0,"RUNNING")]:
                    break
            else:
                print("Both connectors and tasks RUNNING")
                return
        except (URLError,TimeoutError):
            pass
        time.sleep(2)
    raise TimeoutError("Check connector and task status")


if __name__=="__main__":
    action=sys.argv[1]
    ensure_topics(action=="topics")
    if action=="register":
        ensure_connector(json.load(sys.stdin))
    if action!="topics":
        verify()
    if action=="verify":
        with urlopen("http://inventory-streams:7070/ready", timeout=8) as response:
            print(response.read().decode())
