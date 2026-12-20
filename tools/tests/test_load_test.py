"""tests for the load-test step's parsing and summary; they need no docker."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from load_test import Step, mebibytes, parse_args, rate_achieved, summarise

if TYPE_CHECKING:
    from pathlib import Path


def test_the_command_line_becomes_a_named_step() -> None:
    """the step's name, used in log file names, says the stream, the rate and a flash sale."""
    step = parse_args(["events_v3", "de05b-spark-1", "79", "5", "--flash-sale"])
    assert step == Step("events_v3", "de05b-spark-1", 79.0, 5.0, flash_sale=True)
    assert step.name == "events_v3_rate79_flash"
    assert parse_args(["poller_v1", "c", "26.5", "3"]).name == "poller_v1_rate26.5"


def test_docker_memory_is_read_in_mib() -> None:
    """docker switches units as memory grows; every unit comes back in mib."""
    assert mebibytes("1.1GiB / 4GiB") == pytest.approx(1126.4)
    assert mebibytes("25.5MiB / 4GiB") == pytest.approx(25.5)
    assert mebibytes("512KiB / 4GiB") == pytest.approx(0.5)
    with pytest.raises(ValueError, match="cannot read"):
        mebibytes("-- / --")


def test_the_summary_gives_mean_and_peak(tmp_path: Path) -> None:
    """cpu is reported in cpus (150% is 1.5), memory as the peak."""
    stats = tmp_path / "stats.csv"
    stats.write_text(
        "15:00:00,50.00%,900MiB / 4GiB\n15:00:05,150.00%,1.25GiB / 4GiB\n", encoding="utf-8"
    )
    assert summarise(stats) == (
        "cpu mean 1.00, peak 1.50 of 2 cpus; memory peak 1280 MiB of 4096 MiB (2 samples)"
    )


def test_no_samples_stops_loudly(tmp_path: Path) -> None:
    """a step without a single sample has no cpu figure to give, so it says so."""
    stats = tmp_path / "stats.csv"
    stats.write_text("", encoding="utf-8")
    with pytest.raises(SystemExit, match="no cpu or memory samples"):
        summarise(stats)


def test_the_rate_line_is_found_or_missed_out_loud(tmp_path: Path) -> None:
    """the generator's own rate line is quoted; a missing one is named."""
    log = tmp_path / "gen.log"
    log.write_text("start\nachieved 78.9 events/s against a target of 79\n", encoding="utf-8")
    assert rate_achieved(log) == "achieved 78.9 events/s against a target of 79"
    log.write_text("start\n", encoding="utf-8")
    assert rate_achieved(log) == f"no rate line in {log}"
