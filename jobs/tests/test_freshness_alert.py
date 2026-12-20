"""tests for when the freshness alert fires, reminds and clears."""

from __future__ import annotations

import logging
import os
import smtplib
import time
from typing import TYPE_CHECKING
from unittest.mock import MagicMock

import pytest

import freshness_alert
from freshness_alert import AlertState, landing_time, step, waiting_files
from kloudkart.settings import load_settings
from tests.feed_files import write_feed_file
from tests.loops import LoopStoppedError, sleep_then_stop
from tests.stage_rows import STREAM

if TYPE_CHECKING:
    from pathlib import Path


def run(lags: list[float], every: float = 10) -> list[str | None]:
    """feed a list of lags, one check apart, and collect the emails sent."""
    state, sent = AlertState(), []
    for number, lag in enumerate(lags):
        state, subject = step(state, lag, now=number * every)
        sent.append(subject)
    return sent


def test_one_slow_check_does_not_fire() -> None:
    """a single check over 30 seconds is not enough: no flapping."""
    assert run([5, 45, 5, 45, 5]) == [None] * 5


def test_fires_once_then_clears_once() -> None:
    """two checks over fire one email; two checks under clear with one email."""
    assert run([5, 40, 50, 60, 70, 10, 5, 5]) == [
        None,
        None,
        "FIRING",
        None,
        None,
        None,
        "RESOLVED",
        None,
    ]


def test_reminds_every_fifteen_minutes_while_firing() -> None:
    """a long outage sends a reminder every 15 minutes, not one email per check."""
    sent = run([60] * 200)  # 200 checks, 10 seconds apart: about 33 minutes
    assert sent.count("FIRING") == 1
    assert sent.count("STILL FIRING") == 2


def test_only_files_not_yet_loaded_count(tmp_path: Path) -> None:
    """a file already in the tables never makes the feed look stale."""
    for name, landed in (("events_000001_x.csv", 100.0), ("events_000002_x.csv", 200.0)):
        path = tmp_path / name
        path.write_text("x\n", encoding="utf-8")
        os.utime(path, (landed, landed))
    assert waiting_files(tmp_path, {"events_000001_x.csv"}) == [200.0]


def test_a_file_archived_after_the_listing_is_done_not_an_error(tmp_path: Path) -> None:
    """spark can move a file between the listing and the check; it is done, not waiting."""
    path = tmp_path / "events_000001_x.csv"
    path.write_text("x\n", encoding="utf-8")
    os.utime(path, (100.0, 100.0))
    assert landing_time(path) == pytest.approx(100.0)
    path.rename(tmp_path / "moved.csv")
    assert landing_time(path) is None


@pytest.mark.container
@pytest.mark.usefixtures("test_schema")
def test_the_loop_sends_one_email_for_a_stale_feed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """a file waiting 100 s fires on the second check, with one email; the third sends none."""
    monkeypatch.setenv("LANDING_DIR", str(tmp_path))
    monkeypatch.setenv("STREAM_NAME", STREAM)
    waiting = write_feed_file(tmp_path, "events_000001_x.csv", 1)
    landed = time.time() - 100
    os.utime(waiting, (landed, landed))
    smtp = MagicMock()
    monkeypatch.setattr(smtplib, "SMTP", smtp)
    pauses: list[float] = []
    monkeypatch.setattr(freshness_alert, "sleep", sleep_then_stop(3, pauses))
    with pytest.raises(LoopStoppedError):
        freshness_alert.main()
    assert pauses == [10, 10, 10]
    assert logging.getLogger("kafka").level == logging.WARNING
    smtp.assert_called_once_with("mailpit", 1025, timeout=10)
    sent = smtp.return_value.__enter__.return_value.send_message.call_args.args[0]
    assert sent["Subject"].startswith("[FIRING] live shopper data is ")
    assert sent["Subject"].endswith(f" s behind ({STREAM})")
    assert "docs/runbook.md" in sent.get_content()


def test_each_stream_is_measured_on_its_own_source(monkeypatch: pytest.MonkeyPatch) -> None:
    """a stream named kafka_... is measured on the topic; any other in the landing folder."""
    monkeypatch.setattr(freshness_alert, "topic_lag", lambda *_: 42.0)
    monkeypatch.setattr(freshness_alert, "folder_lag", lambda *_: 7.0)
    monkeypatch.setenv("STREAM_NAME", "kafka_v2")
    assert freshness_alert.measure_lag(load_settings()) == pytest.approx(42.0)
    monkeypatch.setenv("STREAM_NAME", "events_v3")
    assert freshness_alert.measure_lag(load_settings()) == pytest.approx(7.0)
