"""Executed once inside a running application container, using its Kafka network."""
import json
import sys

from confluent_kafka import ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import AdminClient, ConfigResource, OffsetSpec
from config import kafka_config as cfg, topics

settings = json.loads(sys.argv[1])
names = dict(orders=topics.TOPIC_ORDERS, payments=topics.TOPIC_PAYMENTS_RESULTS,
             updated=topics.TOPIC_INVENTORY_UPDATED, inventory=topics.TOPIC_INVENTORY_RESULTS)
cdc = [settings["prefix"]+".public."+table for table in ("products", "reservations")]
groups = {cfg.GROUP_INVENTORY: [names["orders"], names["payments"]],
          cfg.GROUP_PAYMENT: [names["inventory"]], cfg.GROUP_NOTIFICATION: [names["payments"]],
          cfg.GROUP_STOCK_VIEW: [names["updated"]], settings["group"]: cdc}
base_scope = set(names.values()).union(cdc)
if "streams" in settings:
    names.update({k:settings[k] for k in ("view","consistency","alerts")})
    groups[settings["streams"]] = [cdc[0], names["view"]]
scope = set(names.values()).union(cdc)
admin = AdminClient({"bootstrap.servers": cfg.BOOTSTRAP_SERVERS, "log_level": 0,
                     "topic.metadata.refresh.interval.ms": 1500})


def group_stats(parts):
    states = {}
    total = 0
    complete = True
    descriptions = admin.describe_consumer_groups(list(groups), request_timeout=2)
    commits = {g: admin.list_consumer_group_offsets(
        [ConsumerGroupTopicPartitions(g, [tp for tp in parts if tp.topic in ts])],
        request_timeout=2)[g] for g, ts in groups.items() if any(tp.topic in ts for tp in parts)}
    ends = admin.list_offsets({tp: OffsetSpec.latest() for tp in parts}, request_timeout=2)
    starts = admin.list_offsets({tp: OffsetSpec.earliest() for tp in parts}, request_timeout=2)
    for g, ts in groups.items():
        states[g] = "UNKNOWN"
        try:
            states[g] = descriptions[g].result().state.name
            offsets = {(tp.topic, tp.partition): tp.offset for tp in commits[g].result().topic_partitions
                       if not tp.error}
            for tp in parts:
                if tp.topic in ts:
                    high = ends[tp].result().offset
                    pos = offsets[tp.topic, tp.partition]
                    if not 0 <= starts[tp].result().offset <= pos <= high:
                        raise ValueError()
                    total += high-pos
        except Exception:
            complete = False
    return states, total if complete else None


def read():
    meta = admin.list_topics(timeout=3)
    if not meta.brokers:
        raise ValueError()
    found = {t: m for t, m in meta.topics.items() if t in scope and not m.error and m.partitions}
    resources = [ConfigResource("topic", t) for t in found]
    configs = admin.describe_configs(resources, request_timeout=2) if resources else {}
    rows = {}
    parts = []
    for resource, future in configs.items():
        t = resource.name
        try:
            minimum = int(future.result()["min.insync.replicas"].value)
        except Exception:
            minimum = None
        for n, p in found[t].partitions.items():
            parts.append(TopicPartition(t, n))
            leader = p.leader if p.leader in meta.brokers else None
            rows[f"{t}:{n}"] = dict(topic=t, partition=n, leader=leader, replicas=list(p.replicas),
                followers=[i for i in p.replicas if i != leader], isr=sorted(p.isrs),
                minimum=minimum, rf=len(p.replicas))
    try:
        states, lag = group_stats(parts)
    except Exception:
        states, lag = dict.fromkeys(groups, "UNKNOWN"), None
    return dict(hosts={i: b.host for i,b in meta.brokers.items()}, rows=rows,
                names=names, topics=len(found), missing=sorted(scope-found.keys()),
                groups=states, lag=lag if len(found)==len(scope) else None,
                uc03_topics=sorted(base_scope), streams_group=settings.get("streams"), cluster_id=meta.cluster_id)


# Closing the host pipe also stops the probe.
for line in sys.stdin:
    try:
        print(json.dumps(read()), flush=True)
    except Exception as error:
        print(json.dumps({"error": type(error).__name__}), flush=True)
