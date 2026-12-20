"""the streaming job: pick up every new feed file and keep postgresql up to date.

run it inside the spark container, where the PG* variables are already set:
    docker compose exec spark spark-submit /opt/kloudkart/jobs/stream_events.py
settings such as STREAM_NAME or TRIGGER_SECONDS are passed with "docker compose exec -e".
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from kloudkart.clean import as_text, clean_lines
from kloudkart.db import create_tables
from kloudkart.schema import SPARK_FILE_GLOB
from kloudkart.session import start_spark
from kloudkart.settings import Settings, load_settings
from kloudkart.sink import STAGE_COLUMN_NAMES, write_batch

if TYPE_CHECKING:
    from collections.abc import Callable

LOG = logging.getLogger("stream_events")


def read_landing(spark: SparkSession, settings: Settings) -> DataFrame:
    """watch the landing folder; every line of every new file becomes one row.

    the files are read as plain text, not as csv, so a file with no header keeps its first
    row and every rejected row keeps its exact text for the quarantine.
    """
    return (
        spark.readStream.format("text")
        .option("pathGlobFilter", SPARK_FILE_GLOB)
        .option("maxFilesPerTrigger", settings.max_files_per_trigger)
        # processed files are moved, never deleted: the feed is evidence
        .option("cleanSource", "archive")
        .option("sourceArchiveDir", str(settings.archive_dir))
        .load(str(settings.landing_dir))
        .select(
            F.col("value").alias("raw_line"),
            F.col("_metadata.file_name").alias("file_name"),
            F.col("_metadata.file_modification_time").alias("landed_at"),
        )
    )


def batch_writer(stream_name: str) -> Callable[[DataFrame, int], None]:
    """build the function spark calls once for every micro-batch."""

    def write(batch: DataFrame, batch_id: int) -> None:
        """bring the batch to the driver as text and write it in one transaction."""
        rows = [tuple(row) for row in as_text(batch, STAGE_COLUMN_NAMES).collect()]
        write_batch(rows, batch_id, stream_name)

    return write


def main() -> None:
    """create the tables, then run the stream until it is stopped."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    settings = load_settings()
    create_tables()
    spark = start_spark(f"kloudkart-{settings.stream_name}")
    query = (
        clean_lines(read_landing(spark, settings), settings.late_after_minutes)
        .writeStream.queryName(settings.stream_name)
        .foreachBatch(batch_writer(settings.stream_name))
        .option("checkpointLocation", str(settings.checkpoint_path))
        .trigger(processingTime=f"{settings.trigger_seconds} seconds")
        .start()
    )
    LOG.info(
        "stream %s started: landing %s, checkpoint %s, a batch every %s s",
        settings.stream_name,
        settings.landing_dir,
        settings.checkpoint_path,
        settings.trigger_seconds,
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
