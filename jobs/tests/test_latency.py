"""Tests for the latency summary; the database ones run in the container."""

from __future__ import annotations

import pytest

from kloudkart.sink import write_batch
from latency import describe, main
from tests.stage_rows import STREAM, stage_row


def test_describe_says_whether_the_target_held() -> None:
    """No file over 30 seconds means the target held; one over means it did not."""
    held = describe("s", ("start", "now"), (10, 3.1, 5.4, 11.0, 0))
    missed = describe("s", ("start", "now"), (10, 3.1, 5.4, 41.0, 1))
    assert "median 3.1 s, p95 5.4 s, worst 11.0 s" in held
    assert "target held" in held
    assert "did NOT hold" in missed


def test_wrong_arguments_print_the_usage(capsys: pytest.CaptureFixture[str]) -> None:
    """No stream name, or too many arguments, is a usage error."""
    assert main([]) == 2
    assert main(["a", "b", "c", "d"]) == 2
    assert "usage" in capsys.readouterr().err


@pytest.mark.container
@pytest.mark.usefixtures("test_schema")
def test_summary_of_a_written_batch(capsys: pytest.CaptureFixture[str]) -> None:
    """A stream with one processed file gives a summary; an unknown stream gives none."""
    write_batch([stage_row()], 0, STREAM)
    assert main([STREAM]) == 0
    assert f"stream {STREAM}, 1 files" in capsys.readouterr().out
    assert main(["no_such_stream"]) == 1
