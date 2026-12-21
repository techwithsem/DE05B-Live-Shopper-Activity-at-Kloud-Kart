"""Tests for a topic stream's freshness lag, against a stand-in for the broker.

They run anywhere; the live check against the real broker is in docs/evidence.
"""

from __future__ import annotations

from dataclasses import dataclass, field

import pytest
from kafka import TopicPartition

from kloudkart import topic_lag
from kloudkart.settings import TopicSettings
from kloudkart.topic_lag import first_waiting, lag_from, sent_at

TOPIC = "shopper-events"


@dataclass(frozen=True)
class Message:
    """The one part of a Kafka message the lag needs: when it was sent, in milliseconds."""

    timestamp: int


@dataclass
class FakeBroker:
    """A stand-in for KafkaConsumer: one topic whose partitions hold messages sent at known times.

    sent[partition] lists the send times, in seconds, of the messages still kept, oldest first;
    the first of them has the offset beginnings[partition], 0 unless given.
    """

    sent: dict[int, list[float]]
    beginnings: dict[int, int] = field(default_factory=dict)
    assigned: list[TopicPartition] = field(default_factory=list)
    at: tuple[TopicPartition, int] | None = None
    closed: bool = False

    def first(self, partition: int) -> int:
        """The offset of the oldest message kept in the partition."""
        return self.beginnings.get(partition, 0)

    def partitions_for_topic(self, topic: str) -> set[int] | None:
        """The partition numbers, or None for a topic the broker does not have."""
        return set(self.sent) if topic == TOPIC else None

    def beginning_offsets(self, partitions: list[TopicPartition]) -> dict[TopicPartition, int]:
        """The offset of the oldest message kept, per partition."""
        return {tp: self.first(tp.partition) for tp in partitions}

    def end_offsets(self, partitions: list[TopicPartition]) -> dict[TopicPartition, int]:
        """The offset the next message will get, per partition."""
        return {tp: self.first(tp.partition) + len(self.sent[tp.partition]) for tp in partitions}

    def assign(self, partitions: list[TopicPartition]) -> None:
        """Take the partitions the next poll reads from."""
        self.assigned = partitions

    def seek(self, partition: TopicPartition, offset: int) -> None:
        """Remember where the next poll reads."""
        self.at = (partition, offset)

    def poll(self, timeout_ms: int, max_records: int) -> dict[TopicPartition, list[Message]]:
        """Hand over the message at the sought offset, or nothing if there is none."""
        assert (timeout_ms, max_records) == (topic_lag.FETCH_TIMEOUT_MS, 1)
        assert self.at is not None
        partition, offset = self.at
        assert self.assigned == [partition]
        index = offset - self.first(partition.partition)
        times = self.sent[partition.partition]
        if not 0 <= index < len(times):
            return {}
        return {partition: [Message(round(times[index] * 1000))]}

    def close(self) -> None:
        """Let go of the broker connection."""
        self.closed = True


@pytest.mark.parametrize(
    ("position", "beginning", "end", "expected"),
    [
        (None, 0, 5, 0),  # Never read: the oldest message kept waits
        (3, 0, 5, 3),  # Read up to 3: offset 3 waits
        (5, 0, 5, None),  # Read to the end: nothing waits
        (2, 4, 9, 4),  # Retention removed 2 and 3: the oldest message kept waits
        (None, 0, 0, None),  # An empty partition
    ],
)
def test_the_first_waiting_message(
    position: int | None, beginning: int, end: int, expected: int | None
) -> None:
    """The oldest unread offset in one partition, or None when it is read to the end."""
    assert first_waiting(position, beginning, end) == expected


def test_the_oldest_unread_message_sets_the_lag() -> None:
    """Partition 0 waits from a message sent at 1003 s; partition 1 is read to its end."""
    broker = FakeBroker({0: [1000.0, 1001.0, 1002.0, 1003.0], 1: [1000.5], 2: []})
    assert lag_from(broker, TOPIC, {"0": 3, "1": 1}, now=1010.0) == pytest.approx(7.0)


def test_a_stream_that_has_read_everything_has_no_lag() -> None:
    """A quiet topic never raises a false alarm, however old its messages are."""
    broker = FakeBroker({0: [1000.0], 1: [1001.0]})
    assert lag_from(broker, TOPIC, {"0": 1, "1": 1}, now=5000.0) == pytest.approx(0.0)


def test_a_partition_never_read_waits_from_its_oldest_message() -> None:
    """With no position yet, a stream starts at the oldest message kept, as Spark does."""
    broker = FakeBroker({0: [1000.0, 1001.0]}, beginnings={0: 10})
    assert lag_from(broker, TOPIC, {}, now=1030.0) == pytest.approx(30.0)


def test_an_unknown_topic_stops_loudly() -> None:
    """A wrong topic name must not look like a topic with nothing waiting."""
    with pytest.raises(RuntimeError, match="does not know the topic"):
        lag_from(FakeBroker({0: []}), "no-such-topic", {}, now=0.0)


def test_a_message_the_broker_does_not_hand_over_stops_loudly() -> None:
    """No answer is not the same as no lag."""
    with pytest.raises(RuntimeError, match="no message at offset 5"):
        sent_at(FakeBroker({0: [1000.0]}), TopicPartition(TOPIC, 0), 5)


def test_the_lag_uses_the_recorded_position_and_lets_go(monkeypatch: pytest.MonkeyPatch) -> None:
    """The position comes from the database, the time from the clock; the connection closes."""
    broker = FakeBroker({0: [1000.0, 1001.0]})
    monkeypatch.setattr(topic_lag, "KafkaConsumer", lambda **_: broker)
    monkeypatch.setattr(topic_lag, "stream_position", lambda _: {TOPIC: {"0": 1}})
    monkeypatch.setattr(topic_lag, "time", lambda: 1011.0)
    settings = TopicSettings("redpanda:9092", TOPIC, 5000, "")
    assert topic_lag.topic_lag("kafka_v2", settings) == pytest.approx(10.0)
    assert broker.closed
