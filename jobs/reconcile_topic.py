"""Check a topic stream the way reconcile.py checks a folder stream, against the topic.

It reads every message the broker still keeps, counts them per batch, and hands the counts
to the same checks reconcile.py runs on the files on disk. Run it in the container with
Spark, because the Kafka reader is Spark's:
    docker compose exec -e STREAM_NAME=kafka_v1 -e PGDATABASE=kloudkart_kafka spark spark-submit
        --master "local[2]" /opt/kloudkart/jobs/reconcile_topic.py --all
(One command, split here to fit.)
The count is only complete while the broker still keeps every message (retention, ADR 06).
"""

from __future__ import annotations

import sys
from typing import TYPE_CHECKING

from kloudkart.session import start_spark
from kloudkart.settings import KAFKA_STREAM_PREFIX, load_settings, load_topic_settings
from kloudkart.topic import message_columns, topic_options
from reconcile import reconcile

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

    from kloudkart.settings import TopicSettings


def messages_on_topic(spark: SparkSession, topic: TopicSettings) -> dict[str, int]:
    """Every batch on the topic, from the oldest kept message to the newest, with its size."""
    counts = (
        spark.read.format("kafka")
        .options(**topic_options(topic))
        .option("endingOffsets", "latest")
        .load()
        .select(*message_columns())
        .groupBy("file_name")
        .count()
        .collect()
    )
    return {str(row["file_name"]): int(row["count"]) for row in counts}


def main(argv: list[str]) -> int:
    """Reconcile one or more topic streams against the messages on the topic."""
    settings = load_settings()
    if settings.source != "kafka":
        sys.stderr.write(
            f"set STREAM_NAME to a topic stream ({KAFKA_STREAM_PREFIX}...): "
            "this checks topic streams; reconcile.py checks folders\n"
        )
        return 2
    spark = start_spark("kloudkart-reconcile-topic")
    try:
        on_topic = messages_on_topic(spark, load_topic_settings())
    finally:
        spark.stop()
    return reconcile(argv, settings, on_topic, "on the topic")


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
