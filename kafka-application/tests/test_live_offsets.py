from concurrent.futures import Future
from types import SimpleNamespace as NS
from unittest import TestCase

from confluent_kafka import TopicPartition
from confluent_kafka.admin import OffsetSpec

from load_testing.flash_sale_metrics import dashboard_partition_stats
from monitoring.offsets import group_offsets, lag


def done(value):
    future = Future()
    if isinstance(value, Exception):
        future.set_exception(value)
    else:
        future.set_result(value)
    return future


class Admin:
    def __init__(self):
        self.bounds_calls = []
        self.commits = {
            "inventory": [TopicPartition("orders", 0, 12),
                          TopicPartition("orders", 1, 18),
                          TopicPartition("payment", 0, 19),
                          TopicPartition("extra", 0, 17)],
            "notification": [TopicPartition("payment", 0, 13)],
        }

    def list_offsets(self, requests, **kwargs):
        self.bounds_calls.append(set(requests))
        return {tp: done(NS(offset=8 if isinstance(spec, type(OffsetSpec.earliest())) else 20))
                for tp, spec in requests.items()}

    def describe_consumer_groups(self, groups, **kwargs):
        owner = NS(member_id="member", host="/192.0.2.1",
                   assignment=NS(topic_partitions=[TopicPartition("orders", 0)]))
        return {group: done(NS(state=NS(name="STABLE" if group == "inventory" else "EMPTY"),
                               members=[owner] if group == "inventory" else [])) for group in groups}

    def list_consumer_group_offsets(self, groups, **kwargs):
        group = groups[0].group_id
        return {group: done(NS(topic_partitions=self.commits[group]))}


class LiveOffsets(TestCase):
    def setUp(self):
        self.admin = Admin()
        self.scope = {"inventory": ["orders", "payment"], "notification": ["payment"]}
        self.parts = {("orders", 0), ("orders", 1), ("payment", 0), ("payment", 1), ("extra", 0)}

    def test_shared_bounds_and_independent_groups(self):
        groups = group_offsets(self.admin, self.scope, self.parts)
        inventory, notification = groups["inventory"], groups["notification"]
        self.assertEqual(len(self.admin.bounds_calls), 2)
        self.assertEqual(self.admin.bounds_calls[0], self.admin.bounds_calls[1])
        self.assertEqual(len(self.admin.bounds_calls[0]), 5)
        self.assertEqual(inventory["topic_lag"], {"extra": 3, "orders": 10, "payment": None})
        self.assertEqual(inventory["committed_topic_lag"]["payment"], 1)
        self.assertEqual(inventory["total_lag"], 14)
        self.assertIsNone(inventory["monitored_lag"])
        self.assertEqual(notification["total_lag"], 7)
        assigned = next(row for row in inventory["partitions"] if row["topic"] == "orders")
        self.assertEqual((assigned["consumer_id"], assigned["partition_assignment"]), ("member", True))
        self.assertFalse(notification["partitions"][0]["partition_assignment"])

    def test_missing_and_invalid_commits(self):
        self.admin.commits["inventory"] = [TopicPartition("orders", 0, -1001),
                                            TopicPartition("orders", 1, 23)]
        inventory = group_offsets(self.admin, self.scope, self.parts)["inventory"]
        self.assertIsNone(inventory["total_lag"])
        self.assertTrue(all(row["consumer_lag"] is None for row in inventory["partitions"]))
        for low, high, current in [(None, 20, 10), (8, None, 10), (8, 20, 7), (8, 20, 21), (8, 20, None)]:
            self.assertIsNone(lag(low, high, current))
        self.assertEqual(lag(8, 20, 20), 0)

    def test_sale_acks_remain_session_scoped(self):
        inventory = group_offsets(self.admin, self.scope, self.parts)["inventory"]
        sample = dict(partitions=[row for row in inventory["partitions"] if row["topic"] == "orders"],
                      state="STABLE", sampled_at="2026-01-01T00:00:00Z", snapshot_id=3, topic="orders",
                      consumer_lag=inventory["topic_lag"]["orders"])
        stats = dashboard_partition_stats(sample, {0: 2, 1: 6})
        self.assertEqual(stats["kafka_snapshot_id"], 3)
        self.assertEqual(stats["consumer_lag"], 10)
        self.assertEqual([(row["sent"], row["lag"]) for row in stats["partitions"]], [(2, 8), (6, 2)])
