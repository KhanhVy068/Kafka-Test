"""Read Kafka group positions without joining any consumer group."""
from confluent_kafka import ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import OffsetSpec


def read_result(future, default=None):
    try:
        return future.result(timeout=3)
    except Exception:
        return default


def lag(low, high, committed):
    if None not in (low, high, committed) and 0 <= low <= committed <= high:
        return high - committed
    return None


def total(values):
    values = list(values)
    return sum(values) if values and None not in values else None


def partition_offsets(admin, keys):
    parts = {key: TopicPartition(*key) for key in keys}
    if not parts:
        return {}
    requests = [
        admin.list_offsets({tp: spec for tp in parts.values()}, request_timeout=2)
        for spec in (OffsetSpec.earliest(), OffsetSpec.latest())
    ]
    bounds = {}
    for key, tp in parts.items():
        low, high = [getattr(read_result(batch[tp]), "offset", None) for batch in requests]
        bounds[key] = (
            low if low is not None and low >= 0 else None,
            high if high is not None and high >= 0 else None,
        )
    return bounds


def group_offsets(admin, scope, available):
    """scope maps each group to its expected topics. available contains observed partitions."""
    if not scope:
        return {}
    descriptions = admin.describe_consumer_groups(list(scope), request_timeout=2)
    offsets = {
        group: admin.list_consumer_group_offsets(
            [ConsumerGroupTopicPartitions(group)], request_timeout=2
        )[group]
        for group in scope
    }
    group_data = {}
    needed = {key for key in available if any(key[0] in topics for topics in scope.values())}
    for group, future in offsets.items():
        description = read_result(descriptions[group])
        result = read_result(future)
        commits = {
            (tp.topic, tp.partition): tp.offset
            for tp in ((result.topic_partitions or []) if result is not None else [])
            if not tp.error and tp.offset >= 0
        }
        owners = {
            (tp.topic, tp.partition): (member.member_id, member.host)
            for member in ((description.members or []) if description is not None else [])
            if member.assignment is not None
            for tp in member.assignment.topic_partitions
        }
        keys = {key for key in available if key[0] in scope[group]} | commits.keys() | owners.keys()
        group_data[group] = (description, result, commits, owners, keys)
        needed.update(keys & available)

    bounds = partition_offsets(admin, needed)
    groups = {}
    for group, (description, result, commits, owners, keys) in group_data.items():
        rows = []
        for topic, partition in sorted(keys):
            key = (topic, partition)
            low, high = bounds.get(key, (None, None))
            committed = commits.get(key)
            consumer, host = owners.get(key, (None, None))
            rows.append(dict(consumer_group=group, topic=topic, partition=partition, committed_offset=committed,
                             log_start_offset=low, log_end_offset=high, consumer_lag=lag(low, high, committed),
                             consumer_id=consumer, consumer_host=host,
                             partition_assignment=(True if consumer else False if description else None)))
        expected_topics = set(scope[group])
        topic_lag = {}
        committed_topic_lag = {}
        for topic in sorted(expected_topics | {r["topic"] for r in rows}):
            topic_rows = [r for r in rows if r["topic"] == topic]
            topic_lag[topic] = total(r["consumer_lag"] for r in topic_rows)
            committed_topic_lag[topic] = total(r["consumer_lag"] for r in topic_rows
                                               if r["committed_offset"] is not None)
        groups[group] = dict(state=description.state.name if description else "UNKNOWN",
                             partitions=rows, topic_lag=topic_lag,
                             committed_topic_lag=committed_topic_lag,
                             total_lag=total(r["consumer_lag"] for r in rows
                                             if r["committed_offset"] is not None) if result else None,
                             monitored_lag=total(topic_lag[t] for t in expected_topics))
    return groups
