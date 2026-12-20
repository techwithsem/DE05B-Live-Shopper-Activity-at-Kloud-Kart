"""settings for every job, read from environment variables so nothing is written into the code."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

# a stream name becomes a folder name and a database value, so keep it plain
_PLAIN_NAME = re.compile(r"^[a-z][a-z0-9_]{0,62}$")


def _text(name: str, default: str) -> str:
    """return an environment variable, or the default when it is unset or blank."""
    return os.environ.get(name, "").strip() or default


def _whole_number(name: str, default: int) -> int:
    """return an environment variable as a positive whole number, or stop with a clear message."""
    raw = _text(name, str(default))
    if not raw.isdigit() or int(raw) == 0:
        msg = f"{name} must be a positive whole number, got {raw!r}"
        raise ValueError(msg)
    return int(raw)


def _plain_name(name: str, default: str) -> str:
    """return an environment variable that must be a short lower-case name."""
    value = _text(name, default)
    if not _PLAIN_NAME.match(value):
        msg = f"{name} must be lower-case letters, digits and underscores, got {value!r}"
        raise ValueError(msg)
    return value


@dataclass(frozen=True)
class Settings:
    """everything a job needs to know about where it runs and how often."""

    landing_dir: Path
    archive_dir: Path
    checkpoint_dir: Path
    stream_name: str
    trigger_seconds: int
    max_files_per_trigger: int
    late_after_minutes: int

    @property
    def checkpoint_path(self) -> Path:
        """the checkpoint folder of this stream; a new stream name always starts a fresh one."""
        return self.checkpoint_dir / self.stream_name


def load_settings() -> Settings:
    """read the settings, with defaults that match the paths in docker-compose.yml."""
    landing_dir = Path(_text("LANDING_DIR", "/opt/kloudkart/landing"))
    return Settings(
        landing_dir=landing_dir,
        # inside the landing folder so a move is a quick rename on the same disk; spark skips
        # folders whose names start with "_", so archived files are never read twice
        archive_dir=Path(_text("ARCHIVE_DIR", str(landing_dir / "_archive"))),
        checkpoint_dir=Path(_text("CHECKPOINT_DIR", "/opt/kloudkart/checkpoints")),
        stream_name=_plain_name("STREAM_NAME", "events_v1"),
        trigger_seconds=_whole_number("TRIGGER_SECONDS", 5),
        max_files_per_trigger=_whole_number("MAX_FILES_PER_TRIGGER", 50),
        late_after_minutes=_whole_number("LATE_AFTER_MINUTES", 30),
    )
