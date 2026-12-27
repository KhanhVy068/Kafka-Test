"""One persistent AdminClient in the same network and configuration as the application."""
from datetime import datetime, timezone
import json
import sys
import time

from confluent_kafka.admin import AdminClient, ConfigResource
from config import kafka_config as cfg, topics
from monitoring.offsets import group_offsets, read_result, total


class Collector:
    def __init__(self, admin, settings):
        self.admin = admin
        self.names = dict(orders=topics.TOPIC_ORDERS, payments=topics.TOPIC_PAYMENTS_RESULTS,
                          updated=topics.TOPIC_INVENTORY_UPDATED, inventory=topics.TOPIC_INVENTORY_RESULTS)
        self.group_ids = dict(inventory=cfg.GROUP_INVENTORY, payment=cfg.GROUP_PAYMENT,
                              notification=cfg.GROUP_NOTIFICATION, stock_view=cfg.GROUP_STOCK_VIEW)
        cdc = [settings["prefix"] + "." + table for table in ("products", "reservations")]
        self.groups = {cfg.GROUP_INVENTORY: [self.names["orders"], self.names["payments"]],
                       cfg.GROUP_PAYMENT: [self.names["inventory"]],
                       cfg.GROUP_NOTIFICATION: [self.names["payments"]],
                       cfg.GROUP_STOCK_VIEW: [self.names["updated"]], settings["group"]: cdc}
        self.base_scope = set(self.names.values()).union(cdc)
        self.streams_group = settings.get("streams")
        if self.streams_group:
            self.names.update({key: settings[key] for key in ("view", "consistency", "alerts")})
            self.groups[self.streams_group] = [cdc[0], self.names["view"]]
        self.names["cdc_inventory"] = cdc[0]
        self.scope = set(self.names.values()).union(cdc)
        self.minimums = {}
        self.config_at = 0

    def min_isr(self, found):
        now = time.monotonic()
        if now - self.config_at >= 10 or self.minimums.keys() != found.keys():
            resources = [ConfigResource("topic", name) for name in found]
            configs = self.admin.describe_configs(resources, request_timeout=2) if resources else {}
            self.minimums = {}
            for resource, future in configs.items():
                config = read_result(future, {})
                minimum = config.get("min.insync.replicas")
                self.minimums[resource.name] = int(minimum.value) if minimum else None
            self.config_at = now
        return self.minimums

    def read(self, replay_groups=()):
        sampled_at = datetime.now(timezone.utc).isoformat()
        meta = self.admin.list_topics(timeout=3)
        if not meta.brokers:
            raise ValueError("No broker metadata")
        available = {(name, n) for name, topic in meta.topics.items() if not topic.error
                     for n, part in topic.partitions.items() if not part.error}
        found = {name: topic for name, topic in meta.topics.items()
                 if name in self.scope and not topic.error and topic.partitions}
        minimums = self.min_isr(found)
        rows = {}
        for name, topic in found.items():
            for partition, part in topic.partitions.items():
                leader = part.leader if part.leader in meta.brokers else None
                rows[f"{name}:{partition}"] = dict(
                    topic=name, partition=partition, leader=leader, replicas=list(part.replicas),
                    followers=[i for i in part.replicas if i != leader], isr=sorted(part.isrs),
                    minimum=minimums.get(name), rf=len(part.replicas))

        scope = dict(self.groups)
        for group in replay_groups or ():
            scope[group] = [self.names["updated"]]
        offsets = group_offsets(self.admin, scope, available)
        return dict(sampled_at=sampled_at, hosts={i: b.host for i, b in meta.brokers.items()}, rows=rows,
                    names=self.names, group_ids=self.group_ids,
                    topics=len(found), missing=sorted(self.scope - found.keys()),
                    groups={g: offsets[g]["state"] for g in self.groups}, group_offsets=offsets,
                    lag=total(offsets[g]["monitored_lag"] for g in self.groups),
                    uc03_topics=sorted(self.base_scope), streams_group=self.streams_group, cluster_id=meta.cluster_id)


def main():
    settings = json.loads(sys.argv[1])
    admin = AdminClient({"bootstrap.servers": settings["bootstrap"], "log_level": 0})
    collector = Collector(admin, settings)
    for line in sys.stdin:
        try:
            print(json.dumps(collector.read(json.loads(line))), flush=True)
        except Exception as error:
            print(json.dumps({"error": type(error).__name__}), flush=True)


if __name__ == "__main__":
    main()
