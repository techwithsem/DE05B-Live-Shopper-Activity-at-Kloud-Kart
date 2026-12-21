"""Read the feed from a Kafka-API topic instead of the landing folder (the stretch).

Each message is one feed line, so a message becomes the same three columns a file line
gives: its text, the name of the batch it came in, and when it arrived. Everything after
that, the cleaning, the quarantine and the write, is the code the folder stream uses.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from pyspark.sql import functions as F

if TYPE_CHECKING:
    from pyspark.sql import Column

    from kloudkart.settings import TopicSettings

# The generator names every batch as the file it would have written, in this header
BATCH_FILE_HEADER = "batch_file"


def batch_name() -> Column:
    """The batch_file header of a message; without one, the topic and partition stand in.

    try_element_at gives null for a message with no headers, where [0] would fail the batch.

    Returns:
        A text column with the batch name.
    """
    header = F.try_element_at(
        F.filter(F.col("headers"), lambda item: item["key"] == F.lit(BATCH_FILE_HEADER)),
        F.lit(1),
    )
    fallback = F.format_string("%s-%d", F.col("topic"), F.col("partition"))
    return F.coalesce(header["value"].cast("string"), fallback)


def message_columns() -> list[Column]:
    """The columns the cleaning needs, made from a Kafka message.

    landed_at is the message timestamp, the time the producer sent it, so the latency is
    measured from the same point as a file's modification time. An empty message (a
    tombstone) becomes an empty line, which the quarantine keeps as cut short.

    Returns:
        The columns raw_line, file_name and landed_at, in that order.
    """
    return [
        F.coalesce(F.col("value").cast("string"), F.lit("")).alias("raw_line"),
        batch_name().alias("file_name"),
        F.col("timestamp").alias("landed_at"),
    ]


def topic_options(topic: TopicSettings) -> dict[str, str]:
    """The options both the stream and the reconciliation read the topic with."""
    return {
        "kafka.bootstrap.servers": topic.bootstrap,
        "subscribe": topic.topic,
        # A new checkpoint starts from the oldest message the broker still keeps
        "startingOffsets": "earliest",
        "includeHeaders": "true",
        # Messages removed by retention before they were read stop the job loudly
        "failOnDataLoss": "true",
    }
