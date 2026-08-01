"""Create the booking topic if it is missing: 3 partitions, 7-day retention (KTD7, KTD15)."""

from confluent_kafka.admin import AdminClient, NewTopic

RETENTION_MS = 7 * 24 * 3600 * 1000


def ensure_topic(bootstrap, topic, partitions=3, retention_ms=RETENTION_MS, timeout=30):
    admin = AdminClient({"bootstrap.servers": bootstrap})
    existing = admin.list_topics(timeout=timeout).topics
    if topic in existing:
        found = len(existing[topic].partitions)
        if found != partitions:
            raise RuntimeError(f"topic {topic} has {found} partitions, expected {partitions}")
        return False
    futures = admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1,
                                            config={"retention.ms": str(retention_ms)})])
    futures[topic].result(timeout)
    return True


def delete_topic(bootstrap, topic, timeout=30):
    if not topic.startswith("booking-"):
        raise ValueError(f"refusing to delete {topic}: only scenario topics (booking-*) are deleted")
    admin = AdminClient({"bootstrap.servers": bootstrap})
    admin.delete_topics([topic])[topic].result(timeout)
