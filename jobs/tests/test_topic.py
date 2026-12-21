"""Tests for turning Kafka messages into feed lines; they run in the container with Spark."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import TYPE_CHECKING

import pytest

from kloudkart.clean import clean_lines
from kloudkart.positions import stream_position
from kloudkart.settings import Settings, TopicSettings
from kloudkart.sink import write_batch
from kloudkart.topic import message_columns, topic_options
from stream_events import batch_writer, read_source
from tests.checkpoint_files import write_plan
from tests.stage_rows import stage_row

if TYPE_CHECKING:
    from pathlib import Path

    from pyspark.sql import SparkSession

pytestmark = pytest.mark.container

# The columns Spark's Kafka reader gives, with the types it gives them
MESSAGE_SCHEMA = (
    "value BINARY, headers ARRAY<STRUCT<key: STRING, value: BINARY>>, "
    "topic STRING, partition INT, timestamp TIMESTAMP"
)
SENT_AT = datetime(2026, 12, 20, 18, 0, tzinfo=timezone.utc)
LINE = "e-1,2026-12-20 17:59:50,s-1,c-1,9001,Fashion,purchase,2,10.00,GHS,mobile,Accra"


def message(value: bytes | None, headers: list[tuple[str, bytes]]) -> tuple[object, ...]:
    """One message as Spark's Kafka reader would hand it over."""
    return (value, headers, "shopper-events", 2, SENT_AT)


def test_a_message_becomes_a_feed_line(spark: SparkSession) -> None:
    """The text, the batch name from the header, and the send time come through."""
    rows = spark.createDataFrame(
        [message(LINE.encode(), [("batch_file", b"events_000001_x.csv")])], MESSAGE_SCHEMA
    )
    got = rows.select(*message_columns()).collect()[0]
    assert got["raw_line"] == LINE
    assert got["file_name"] == "events_000001_x.csv"
    assert got["landed_at"] == SENT_AT.replace(tzinfo=None)


def test_missing_header_and_empty_message_are_kept(spark: SparkSession) -> None:
    """No batch header names the partition instead; an empty message is quarantined."""
    rows = spark.createDataFrame([message(None, [])], MESSAGE_SCHEMA)
    lines = rows.select(*message_columns())
    got = clean_lines(lines, 30).collect()[0]
    assert got["file_name"] == "shopper-events-2"
    assert not got["raw_line"]
    assert got["reason"] == "cut_short"


def test_a_clean_message_cleans_like_a_file_line(spark: SparkSession) -> None:
    """After the three columns, the folder's cleaning runs unchanged."""
    rows = spark.createDataFrame([message(LINE.encode(), [])], MESSAGE_SCHEMA)
    got = clean_lines(rows.select(*message_columns()), 30).collect()[0]
    assert got["reason"] is None
    assert (got["event_type"], got["quantity"], got["device"]) == ("purchase", 2, "mobile")


def test_topic_options_read_from_the_start_and_fail_on_loss() -> None:
    """A new checkpoint starts at the oldest kept message; lost messages stop the job."""
    options = topic_options(TopicSettings("redpanda:9092", "shopper-events", 5000, ""))
    assert options["startingOffsets"] == "earliest"
    assert options["failOnDataLoss"] == "true"
    assert options["subscribe"] == "shopper-events"


@pytest.mark.parametrize("stream", ["events_v3", "kafka_v1"])
def test_the_job_reads_the_source_its_name_says(
    spark: SparkSession, tmp_path: Path, stream: str
) -> None:
    """Both readers hand the cleaning the same three columns; only the reader changes."""
    settings = Settings(tmp_path, tmp_path, stream, "scoreboard_v3", 5, 50, 30)
    lines = read_source(spark, settings)
    assert lines.isStreaming
    assert lines.columns == ["raw_line", "file_name", "landed_at"]


@pytest.mark.usefixtures("test_schema")
def test_a_topic_batch_records_where_it_ends(spark: SparkSession, tmp_path: Path) -> None:
    """The writer takes the batch's end from Spark's plan and keeps it with the batch."""
    settings = Settings(tmp_path, tmp_path, "kafka_t", "scoreboard_v3", 5, 50, 30)
    write_plan(settings.checkpoint_path, 0, '{"shopper-events":{"0":1,"1":0}}')
    rows = spark.createDataFrame([message(LINE.encode(), [])], MESSAGE_SCHEMA)
    batch_writer(settings)(clean_lines(rows.select(*message_columns()), 30), 0)
    assert stream_position("kafka_t") == {"shopper-events": {"0": 1, "1": 0}}


@pytest.mark.usefixtures("test_schema")
def test_a_resumed_stream_starts_at_the_old_position(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With RESUME_FROM, the new stream's start is the old one's position, recorded at once."""
    write_batch([stage_row()], 0, "kafka_old", positions=[("shopper-events", 0, 5)])
    monkeypatch.setenv("RESUME_FROM", "kafka_old")
    settings = Settings(tmp_path, tmp_path, "kafka_new", "scoreboard_v3", 5, 50, 30)
    assert read_source(spark, settings).isStreaming
    assert stream_position("kafka_new") == {"shopper-events": {"0": 5}}
