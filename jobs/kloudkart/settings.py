"""Settings for every job, read from environment variables so nothing is written into the code."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

from kloudkart.scoreboard import DEFAULT_TABLE

# A stream or table name becomes a folder name or part of the SQL, so keep it plain
_PLAIN_NAME = re.compile(r"^[a-z][a-z0-9_]{0,62}$")

# A stream whose name starts with this reads the Kafka-API topic instead of the landing
# folder (the stretch, ADR 06). The name alone decides, so a stream and its source can never
# disagree, and the reconciliation knows which source to count against.
KAFKA_STREAM_PREFIX = "kafka_"


def _text(name: str, default: str) -> str:
    """Return an environment variable, or the default when it is unset or blank."""
    return os.environ.get(name, "").strip() or default


def _whole_number(name: str, default: int) -> int:
    """Return an environment variable as a positive whole number, or stop with a clear message."""
    raw = _text(name, str(default))
    if not raw.isdigit() or int(raw) == 0:
        msg = f"{name} must be a positive whole number, got {raw!r}"
        raise ValueError(msg)
    return int(raw)


def _plain_name(name: str, default: str) -> str:
    """Return an environment variable that must be a short lower-case name."""
    value = _text(name, default)
    if not _PLAIN_NAME.match(value):
        msg = f"{name} must be lower-case letters, digits and underscores, got {value!r}"
        raise ValueError(msg)
    return value


@dataclass(frozen=True)
class Settings:
    """Everything a job needs to know about where it runs and how often."""

    landing_dir: Path
    checkpoint_dir: Path
    stream_name: str
    scoreboard_table: str
    trigger_seconds: int
    max_files_per_trigger: int
    late_after_minutes: int

    @property
    def source(self) -> str:
        """Where this stream reads the feed: "kafka" for a topic stream, else "folder"."""
        return "kafka" if self.stream_name.startswith(KAFKA_STREAM_PREFIX) else "folder"

    @property
    def archive_dir(self) -> Path:
        """Where finished files are moved, never deleted.

        Inside the landing folder, so a move is a quick rename on the same disk. The job
        watches only files directly in the landing folder, so archived files are never read
        twice.
        """
        return self.landing_dir / "_archive"

    @property
    def checkpoint_path(self) -> Path:
        """The checkpoint folder of this stream; a new stream name always starts a fresh one."""
        return self.checkpoint_dir / self.stream_name

    @property
    def stop_file(self) -> Path:
        """The file an operator creates to stop this stream between two batches."""
        return self.checkpoint_dir / f"{self.stream_name}.stop"


def load_settings() -> Settings:
    """Read the settings, with defaults that match the paths in docker-compose.yml."""
    return Settings(
        landing_dir=Path(_text("LANDING_DIR", "/opt/kloudkart/landing")),
        checkpoint_dir=Path(_text("CHECKPOINT_DIR", "/opt/kloudkart/checkpoints")),
        # events_v3 since drill 2 on 20 Dec 2026; events_v1 and events_v2 are retired streams
        stream_name=_plain_name("STREAM_NAME", "events_v3"),
        scoreboard_table=_plain_name("SCOREBOARD_TABLE", DEFAULT_TABLE),
        trigger_seconds=_whole_number("TRIGGER_SECONDS", 5),
        max_files_per_trigger=_whole_number("MAX_FILES_PER_TRIGGER", 50),
        late_after_minutes=_whole_number("LATE_AFTER_MINUTES", 30),
    )


@dataclass(frozen=True)
class TopicSettings:
    """Where a topic stream finds the broker and the topic, and how much it takes at once.

    resume_from names an old topic stream: a new stream with no checkpoint yet then starts
    at the position the old one recorded, instead of at the oldest message kept.
    """

    bootstrap: str
    topic: str
    max_offsets_per_trigger: int
    resume_from: str


def load_topic_settings() -> TopicSettings:
    """Read the topic settings; only a stream named kafka_... Uses them."""
    return TopicSettings(
        # docker-compose.yml sets KAFKA_BOOTSTRAP for the Spark container
        bootstrap=_text("KAFKA_BOOTSTRAP", "redpanda:9092"),
        topic=_text("KAFKA_TOPIC", "shopper-events"),
        # About the lines of the 50 files a folder batch may take, so batches are alike
        max_offsets_per_trigger=_whole_number("MAX_OFFSETS_PER_TRIGGER", 5000),
        # A stream name, so held to the same plain form; empty means "not resuming"
        resume_from=_plain_name("RESUME_FROM", "") if _text("RESUME_FROM", "") else "",
    )
