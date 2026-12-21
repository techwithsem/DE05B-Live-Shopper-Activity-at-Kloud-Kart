"""How far a topic stream is behind: how long ago the oldest message it has not read was sent.

It is the folder alert's measure, for a topic: a waiting message stands for a waiting file,
and the time the producer sent it for the time the file landed. The stream's position comes
from topic_offsets, which the job moves with every batch; the broker gives the rest.
kafka-python, a small client with no other packages, talks to the broker, so the alert needs
no Spark. It reads with no consumer group and commits nothing, so it never moves the
stream's position, or anyone else's.
"""

from __future__ import annotations

from time import time
from typing import TYPE_CHECKING

from kafka import KafkaConsumer, TopicPartition

from kloudkart.positions import stream_position

if TYPE_CHECKING:
    from kloudkart.settings import TopicSettings

# How long the broker may take to hand over one message before the check stops loudly
FETCH_TIMEOUT_MS = 5000


def first_waiting(position: int | None, beginning: int, end: int) -> int | None:
    """The offset of the oldest message the stream has not read in one partition.

    A partition with no recorded position starts at the oldest message kept, as a new
    checkpoint does. A position before the oldest message kept means retention removed
    messages the stream never read: the job stops on that (failOnDataLoss), and the oldest
    message kept is still the first one waiting.

    Returns:
        An offset, or None when the stream has read up to the end of the partition.
    """
    start = beginning if position is None else max(position, beginning)
    return start if start < end else None


def sent_at(consumer: KafkaConsumer, partition: TopicPartition, offset: int) -> float:
    """When the producer sent the message at this offset, in seconds since 1970.

    Returns:
        The message's timestamp, the same time the job records as landed_at.

    Raises:
        RuntimeError: The broker did not hand the message over in time.
    """
    consumer.assign([partition])
    consumer.seek(partition, offset)
    records = consumer.poll(timeout_ms=FETCH_TIMEOUT_MS, max_records=1).get(partition, [])
    if not records:
        msg = f"the broker sent no message at offset {offset} of {partition} in time"
        raise RuntimeError(msg)
    return float(records[0].timestamp) / 1000


def lag_from(consumer: KafkaConsumer, topic: str, position: dict[str, int], now: float) -> float:
    """Seconds since the oldest message the stream has not read was sent.

    Returns:
        The lag, or 0 when the stream has read every partition to its end.

    Raises:
        RuntimeError: The broker does not know the topic.
    """
    numbers = consumer.partitions_for_topic(topic)
    if not numbers:
        msg = f"the broker does not know the topic {topic!r}"
        raise RuntimeError(msg)
    partitions = [TopicPartition(topic, number) for number in sorted(numbers)]
    beginnings = consumer.beginning_offsets(partitions)
    ends = consumer.end_offsets(partitions)
    sent: list[float] = []
    for partition in partitions:
        recorded = position.get(str(partition.partition))
        offset = first_waiting(recorded, beginnings[partition], ends[partition])
        if offset is not None:
            sent.append(sent_at(consumer, partition, offset))
    return max(0.0, now - min(sent)) if sent else 0.0


def topic_lag(stream: str, topic: TopicSettings) -> float:
    """The freshness lag of a topic stream, measured now, with a new connection each time.

    Returns:
        Seconds since the oldest unread message was sent, or 0 when nothing is waiting.
    """
    position = stream_position(stream).get(topic.topic, {})
    consumer = KafkaConsumer(
        bootstrap_servers=topic.bootstrap,
        client_id="kloudkart-freshness-alert",
        group_id=None,
        enable_auto_commit=False,
    )
    try:
        return lag_from(consumer, topic.topic, position, time())
    finally:
        consumer.close()
