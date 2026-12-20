"""tests for when the freshness alert fires, reminds and clears."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

from freshness_alert import AlertState, step, waiting_files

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
