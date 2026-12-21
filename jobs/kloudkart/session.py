"""Start Spark the same way for the job and for the tests."""

from __future__ import annotations

from pyspark.sql import SparkSession


def start_spark(app_name: str) -> SparkSession:
    """Start Spark in UTC, so every time in the feed and in the tables means the same moment."""
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        # A value that does not fit a layout becomes null instead of an upgrade error
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .getOrCreate()
    )
