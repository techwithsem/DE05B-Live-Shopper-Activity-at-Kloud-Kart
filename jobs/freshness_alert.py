"""email a person when the feed stops being fresh, and again when it recovers.

freshness lag = now minus the landing time of the oldest file that has landed but is not
yet in the tables. for a stream that reads the topic (kafka_...), the oldest message it has
not read stands for the file, and the time it was sent for the landing time (topic_lag.py).
when nothing is waiting the lag is 0, so a quiet feed never raises a false alarm. the alert
fires after 2 checks in a row over 30 seconds, reminds at most every 15 minutes while it
lasts, and clears after 2 checks in a row back under. the reasons for these numbers are in
docs/decisions/ADR-05-freshness-alert.md.

it runs as its own service, defined in docker-compose.override.yml, with a quarter of a
cpu so it never uses spark's 2. docker starts it again if it crashes or the machine
reboots; after a restart it begins with no alert firing and needs 2 checks to fire again:
    docker compose --profile alerts up -d
to watch a topic stream, give the stream and its database (runbook, section 9):
    docker compose run -d --no-deps -e STREAM_NAME=kafka_v2 -e PGDATABASE=kloudkart_kafka
        freshness_alert
(one command, split here to fit.)
"""

from __future__ import annotations

import logging
import os
import smtplib
from dataclasses import dataclass, replace
from email.message import EmailMessage
from time import sleep, time
from typing import TYPE_CHECKING

from kloudkart.db import connect
from kloudkart.schema import FILE_PATTERNS
from kloudkart.settings import load_settings, load_topic_settings
from kloudkart.topic_lag import topic_lag

if TYPE_CHECKING:
    from pathlib import Path

    from kloudkart.settings import Settings

LOG = logging.getLogger("freshness_alert")

THRESHOLD_SECONDS = 30
CHECK_EVERY_SECONDS = 10
CHECKS_TO_CHANGE = 2
REMIND_EVERY_SECONDS = 15 * 60

PROCESSED_FILES = """
SELECT file_name FROM processed_files WHERE stream_name = %(stream)s
"""


@dataclass(frozen=True)
class AlertState:
    """what the checker remembers between checks."""

    firing: bool = False
    in_a_row: int = 0
    last_sent: float = 0.0


def step(state: AlertState, lag: float, now: float) -> tuple[AlertState, str | None]:
    """decide the next state and which email, if any, to send now."""
    over = lag > THRESHOLD_SECONDS
    # count checks in a row that disagree with the current state; agreeing resets the count
    in_a_row = state.in_a_row + 1 if over != state.firing else 0
    if in_a_row >= CHECKS_TO_CHANGE:
        subject = "FIRING" if over else "RESOLVED"
        return AlertState(firing=over, in_a_row=0, last_sent=now), subject
    if state.firing and over and now - state.last_sent >= REMIND_EVERY_SECONDS:
        return replace(state, in_a_row=0, last_sent=now), "STILL FIRING"
    return replace(state, in_a_row=in_a_row), None


def landing_time(path: Path) -> float | None:
    """when the file landed, or none if it was moved to the archive after the folder was listed.

    spark archives a batch's files only after the batch is in the tables, so a file that has
    just gone is done, not waiting. the unannounced drill on 20 dec 2026 found this: while the
    job caught up, a file was archived between the listing and this check, and the alert
    crashed (docs/postmortem.md).

    Returns:
        the file's modification time, or none when it is no longer in the folder.
    """
    try:
        return path.stat().st_mtime
    except FileNotFoundError:
        return None


def waiting_files(landing_dir: Path, done: set[str]) -> list[float]:
    """landing times of files in the folder that are not in the tables yet."""
    paths = [path for pattern in FILE_PATTERNS for path in landing_dir.glob(pattern)]
    landed = [landing_time(path) for path in paths if path.name not in done]
    return [when for when in landed if when is not None]


def folder_lag(landing_dir: Path, stream: str) -> float:
    """seconds since the oldest waiting file landed, or 0 when nothing is waiting."""
    with connect() as conn:
        done = {str(row[0]) for row in conn.execute(PROCESSED_FILES, {"stream": stream})}
    landed = waiting_files(landing_dir, done)
    return max(0.0, time() - min(landed)) if landed else 0.0


def measure_lag(settings: Settings) -> float:
    """the stream's freshness lag, from the source it reads: the folder or the topic."""
    if settings.source == "kafka":
        return topic_lag(settings.stream_name, load_topic_settings())
    return folder_lag(settings.landing_dir, settings.stream_name)


def send(subject: str, lag: float, stream: str) -> None:
    """send one email to the on-call address through the mail server named in the environment."""
    message = EmailMessage()
    message["From"] = "kloudkart-pipeline@kloudkart.example"
    message["To"] = os.environ.get("ALERT_TO", "data-oncall@kloudkart.example")
    message["Subject"] = f"[{subject}] live shopper data is {lag:.0f} s behind ({stream})"
    message.set_content(
        f"The oldest data waiting to be loaded arrived {lag:.0f} seconds ago.\n"
        f"The target is {THRESHOLD_SECONDS} seconds.\n"
        "First step: follow 'The freshness alert fired' in docs/runbook.md.\n"
    )
    host = os.environ.get("SMTP_HOST", "mailpit")
    port = int(os.environ.get("SMTP_PORT", "1025"))
    with smtplib.SMTP(host, port, timeout=10) as server:
        server.send_message(message)


def main() -> None:
    """check every 10 seconds until stopped."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    # kafka-python logs each connection at info, about 20 lines a check; keep its warnings
    logging.getLogger("kafka").setLevel(logging.WARNING)
    settings = load_settings()
    state = AlertState()
    while True:
        lag = measure_lag(settings)
        state, subject = step(state, lag, time())
        LOG.info("lag %.1f s, firing %s", lag, state.firing)
        if subject:
            send(subject, lag, settings.stream_name)
            LOG.warning("sent %s email, lag %.1f s", subject, lag)
        sleep(CHECK_EVERY_SECONDS)


if __name__ == "__main__":
    main()
