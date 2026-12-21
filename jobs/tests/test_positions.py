"""Tests for where a topic stream has read up to.

Spark's plan, the copy kept in the database with every batch, and a new stream that resumes
where an old one stopped.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

import pytest

from kloudkart.checkpoint import planned_offsets
from kloudkart.db import connect
from kloudkart.positions import resume_position, stream_position
from kloudkart.sink import write_batch
from tests.checkpoint_files import write_plan
from tests.stage_rows import stage_row

if TYPE_CHECKING:
    from pathlib import Path

TOPIC = "shopper-events"
POSITIONS = """
SELECT topic_partition, next_offset, batch_id FROM topic_offsets
WHERE stream_name = %(stream)s ORDER BY topic_partition
"""


def positions_of(stream: str) -> list[tuple[int, int, int]]:
    """The recorded (partition, next offset, batch) rows of one stream."""
    with connect() as conn:
        rows = conn.execute(POSITIONS, {"stream": stream}).fetchall()
    return [(int(partition), int(offset), int(batch)) for partition, offset, batch in rows]


def test_a_topic_plan_gives_every_partition_in_order(tmp_path: Path) -> None:
    """The end of a topic batch is read from Spark's plan, one position per partition."""
    write_plan(tmp_path, 7, '{"shopper-events":{"2":4124,"0":4313,"1":4184}}')
    assert planned_offsets(tmp_path, 7) == [(TOPIC, 0, 4313), (TOPIC, 1, 4184), (TOPIC, 2, 4124)]


def test_a_folder_plan_is_refused_not_misread(tmp_path: Path) -> None:
    """A folder stream's plan holds a file log number, which stops loudly."""
    write_plan(tmp_path, 3, '{"logOffset":3}')
    with pytest.raises(ValueError, match="holds no topic position"):
        planned_offsets(tmp_path, 3)


@pytest.mark.container
@pytest.mark.usefixtures("test_schema")
def test_each_batch_moves_the_position_and_never_back() -> None:
    """The position moves with the batch that read up to it; a replay changes nothing."""
    write_batch([stage_row()], 0, "kafka_t", positions=[(TOPIC, 0, 5), (TOPIC, 1, 7)])
    second = [stage_row(event_id="e-2", row_hash="content-2")]
    write_batch(second, 1, "kafka_t", positions=[(TOPIC, 0, 9)])
    # Spark replays batch 0 after a crash: the claim skips it before anything moves
    write_batch([stage_row()], 0, "kafka_t", positions=[(TOPIC, 0, 5)])
    # A position behind the recorded one never moves it back
    third = [stage_row(event_id="e-3", row_hash="content-3")]
    write_batch(third, 2, "kafka_t", positions=[(TOPIC, 0, 4)])
    assert positions_of("kafka_t") == [(0, 9, 2), (1, 7, 0)]


@pytest.mark.container
@pytest.mark.usefixtures("test_schema")
def test_a_folder_batch_records_no_position() -> None:
    """Only a stream that reads the topic has a position to keep."""
    write_batch([stage_row()], 0, "events_t")
    assert positions_of("events_t") == []


@pytest.mark.container
@pytest.mark.usefixtures("test_schema")
def test_a_new_stream_resumes_where_the_old_one_stopped() -> None:
    """Spark gets the old stream's position, and the new stream's start is recorded at once."""
    write_batch([stage_row()], 0, "kafka_old", positions=[(TOPIC, 0, 5), (TOPIC, 1, 7)])
    start = resume_position("kafka_new", "kafka_old")
    assert json.loads(start) == {TOPIC: {"0": 5, "1": 7}}
    assert positions_of("kafka_new") == [(0, 5, -1), (1, 7, -1)]


@pytest.mark.container
@pytest.mark.usefixtures("test_schema")
def test_a_stream_that_has_a_position_keeps_it() -> None:
    """A restart with RESUME_FROM still set leaves the stream's own position alone."""
    write_batch([stage_row()], 0, "kafka_old", positions=[(TOPIC, 0, 5)])
    own = [stage_row(event_id="e-2", row_hash="content-2")]
    write_batch(own, 0, "kafka_new", positions=[(TOPIC, 0, 8)])
    resume_position("kafka_new", "kafka_old")
    assert stream_position("kafka_new") == {TOPIC: {"0": 8}}


@pytest.mark.container
@pytest.mark.usefixtures("test_schema")
def test_resuming_from_a_stream_with_no_position_stops_loudly() -> None:
    """A mistyped RESUME_FROM must not quietly start from the oldest message instead."""
    with pytest.raises(ValueError, match="RESUME_FROM=kafka_typo"):
        resume_position("kafka_new", "kafka_typo")
    assert positions_of("kafka_new") == []
