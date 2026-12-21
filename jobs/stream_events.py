"""The streaming job: pick up every new feed file and keep PostgreSQL up to date.

Run it inside the Spark container, where the PG* variables are already set:
    docker compose exec spark spark-submit --master "local[2]" /opt/kloudkart/jobs/stream_events.py
Settings such as STREAM_NAME or TRIGGER_SECONDS are passed with "docker compose exec -e".
A stream named kafka_... (STREAM_NAME=kafka_v1) reads the Kafka-API topic instead of the
folder (runbook, section 9); only the reader changes.
To stop it cleanly between two batches, create its stop file (docs/runbook.md):
    docker compose exec spark touch /opt/kloudkart/checkpoints/events_v3.stop
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from kloudkart.checkpoint import last_planned_batch, planned_offsets
from kloudkart.clean import as_text, clean_lines
from kloudkart.db import connect, create_tables
from kloudkart.positions import resume_position
from kloudkart.schema import SPARK_FILE_GLOB
from kloudkart.session import start_spark
from kloudkart.settings import Settings, load_settings, load_topic_settings
from kloudkart.sink import STAGE_COLUMN_NAMES, write_batch
from kloudkart.topic import message_columns, topic_options

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from pyspark.sql.streaming.query import StreamingQuery

LOG = logging.getLogger("stream_events")
STOP_CHECK_SECONDS = 1

LAST_CLAIMED_BATCH = """
SELECT coalesce(max(batch_id), -1) FROM processed_batches WHERE stream_name = %(stream)s
"""


def refuse_stale_checkpoint(settings: Settings) -> None:
    """Stop if the database has claimed a batch that the checkpoint never planned.

    Spark plans a batch in its checkpoint before the batch can be claimed, so a correct
    checkpoint is never behind the database. One that is behind was lost, or restored from
    an old copy: Spark would number its batches from there again, the batch claim would take
    each one for a batch already applied and skip it, and new files would be archived unread.
    A new stream name starts cleanly instead (docs/runbook.md, drill 2).

    Raises:
        RuntimeError: The database is ahead of the checkpoint.
    """
    planned = last_planned_batch(settings.checkpoint_path)
    with connect() as conn:
        row = conn.execute(LAST_CLAIMED_BATCH, {"stream": settings.stream_name}).fetchone()
    claimed = -1 if row is None else int(row[0])
    if claimed > planned:
        msg = (
            f"stream {settings.stream_name}: the database has claimed batch {claimed}, but the "
            f"checkpoint at {settings.checkpoint_path} only reaches batch {planned}. use the "
            "current checkpoint, or start with a new STREAM_NAME as the runbook says"
        )
        raise RuntimeError(msg)


def read_landing(spark: SparkSession, settings: Settings) -> DataFrame:
    """Watch the landing folder; every line of every new file becomes one row.

    The files are read as plain text, not as CSV, so a file with no header keeps its first
    row and every rejected row keeps its exact text for the quarantine.

    Returns:
        A streaming frame with the columns raw_line, file_name and landed_at.
    """
    return (
        spark.readStream.format("text")
        .option("maxFilesPerTrigger", settings.max_files_per_trigger)
        # Processed files are moved, never deleted: the feed is evidence
        .option("cleanSource", "archive")
        .option("sourceArchiveDir", str(settings.archive_dir))
        # A file pattern, not the bare folder: Spark only accepts an archive inside the
        # landing folder when the archive cannot match what it watches
        .load(str(settings.landing_dir / SPARK_FILE_GLOB))
        .select(
            F.col("value").alias("raw_line"),
            F.col("_metadata.file_name").alias("file_name"),
            F.col("_metadata.file_modification_time").alias("landed_at"),
        )
    )


def read_topic(spark: SparkSession, settings: Settings) -> DataFrame:
    """Follow the topic; every message becomes one row, shaped like a line from a file.

    Spark keeps its position in the topic, an offset per partition, in the checkpoint, and
    each batch also records it in the database. With RESUME_FROM, a new stream starts at
    the position an old stream recorded; Spark uses a starting position only while the
    checkpoint is empty, so a restart always carries on from the checkpoint.

    Returns:
        A streaming frame with the same three columns read_landing gives.
    """
    topic = load_topic_settings()
    options = topic_options(topic)
    if topic.resume_from:
        start = resume_position(settings.stream_name, topic.resume_from)
        options["startingOffsets"] = start
        LOG.info("RESUME_FROM=%s: a new checkpoint starts at %s", topic.resume_from, start)
    return (
        spark.readStream.format("kafka")
        .options(**options)
        .option("maxOffsetsPerTrigger", topic.max_offsets_per_trigger)
        .load()
        .select(*message_columns())
    )


def read_source(spark: SparkSession, settings: Settings) -> DataFrame:
    """Read the feed from the folder, or from the topic for a stream named kafka_..."""
    if settings.source == "kafka":
        return read_topic(spark, settings)
    return read_landing(spark, settings)


def batch_writer(settings: Settings) -> Callable[[DataFrame, int], None]:
    """Build the function Spark calls once for every micro-batch."""

    def write(batch: DataFrame, batch_id: int) -> None:
        """Bring the batch to the driver as text and write it in one transaction.

        A topic batch also records where it ends in each partition, read from the plan
        Spark wrote before running it, so a replay records the same numbers.
        """
        rows = [tuple(row) for row in as_text(batch, STAGE_COLUMN_NAMES).collect()]
        positions = (
            planned_offsets(settings.checkpoint_path, batch_id)
            if settings.source == "kafka"
            else []
        )
        write_batch(rows, batch_id, settings.stream_name, settings.scoreboard_table, positions)

    return write


def run_until_stopped(query: StreamingQuery, stop_file: Path) -> None:
    """Wait on the stream; once the stop file appears, stop it while no batch is running.

    If a batch starts in the instant between the check and the stop, its transaction rolls
    back and Spark runs it again on the next start, so even that case loses nothing.
    """
    while not query.awaitTermination(STOP_CHECK_SECONDS):
        if stop_file.exists() and not query.status["isTriggerActive"]:
            LOG.info("stop file found: stopping %s between batches", query.name)
            query.stop()
            stop_file.unlink()
            return


def main() -> None:
    """Create the tables, then run the stream until it is stopped."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    settings = load_settings()
    if settings.stop_file.exists():
        # Left over from an earlier stop; keeping it would stop this run at once
        LOG.info("removing an old stop file, %s", settings.stop_file)
        settings.stop_file.unlink()
    create_tables()
    refuse_stale_checkpoint(settings)
    spark = start_spark(f"kloudkart-{settings.stream_name}")
    query = (
        clean_lines(read_source(spark, settings), settings.late_after_minutes)
        .writeStream.queryName(settings.stream_name)
        .foreachBatch(batch_writer(settings))
        .option("checkpointLocation", str(settings.checkpoint_path))
        .trigger(processingTime=f"{settings.trigger_seconds} seconds")
        .start()
    )
    source = (
        f"topic {load_topic_settings().topic}"
        if settings.source == "kafka"
        else str(settings.landing_dir)
    )
    LOG.info(
        "stream %s started: reading %s, checkpoint %s, scoreboard %s, a batch every %s s",
        settings.stream_name,
        source,
        settings.checkpoint_path,
        settings.scoreboard_table,
        settings.trigger_seconds,
    )
    run_until_stopped(query, settings.stop_file)


if __name__ == "__main__":
    main()
