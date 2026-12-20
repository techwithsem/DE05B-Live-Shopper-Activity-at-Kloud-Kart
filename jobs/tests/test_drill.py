"""tests for the unannounced drill: what counts as the job, when it refuses, and the kill.

the kill tests never look at the real /proc: a stand-in folder lists one throwaway sleep
process as the job, so running the tests beside the live job can never kill it.
"""

from __future__ import annotations

import signal
import subprocess  # noqa: S404 - starts a throwaway sleep for the drill to kill
from typing import TYPE_CHECKING

import psycopg
import pytest

import drill
from kloudkart.db import connect
from kloudkart.sink import write_batch
from tests.stage_rows import STREAM, stage_row

if TYPE_CHECKING:
    from pathlib import Path

JAVA = [
    "/opt/java/openjdk/bin/java",
    "-cp",
    "/opt/spark/jars/*",
    "org.apache.spark.deploy.SparkSubmit",
    "--master",
    "local[2]",
    "/opt/kloudkart/jobs/stream_events.py",
]
DRIVER = ["python3", "/opt/kloudkart/jobs/stream_events.py"]
OPEN_A_WRITE = """
INSERT INTO processed_batches (stream_name, batch_id, line_count) VALUES ('drill_test', 0, 1)
"""


def fake_proc(root: Path, processes: dict[str, list[str]]) -> Path:
    """a stand-in for /proc: a folder per process id, with its command line if it has one.

    Returns:
        the stand-in folder.
    """
    for pid, argv in processes.items():
        folder = root / pid
        folder.mkdir(parents=True)
        if argv:
            (folder / "cmdline").write_bytes("\0".join(argv).encode() + b"\0")
    return root


def throwaway_process() -> subprocess.Popen[bytes]:
    """a process that does nothing for a minute, for the drill to kill."""
    return subprocess.Popen(["/bin/sleep", "60"])


@pytest.mark.parametrize("argv", [JAVA, DRIVER])
def test_the_java_process_and_the_driver_are_the_job(argv: list[str]) -> None:
    """both processes of the running job are found by their command line."""
    assert drill.is_the_job(argv)


@pytest.mark.parametrize(
    "argv",
    [
        ["pgrep", "-af", "stream_events.py"],
        ["python3", "-m", "pytest", "tests/test_stream_events.py"],
        ["python3", "/opt/kloudkart/jobs/drill.py", "120", "480"],
        [],
    ],
)
def test_nothing_else_is_the_job(argv: list[str]) -> None:
    """a grep or a test run that names the script is never mistaken for the job."""
    assert not drill.is_the_job(argv)


def test_finds_the_job_among_the_processes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """a process that ended while being read, and folders that are not processes, are skipped."""
    processes = {"100": JAVA, "101": DRIVER, "102": ["bash"], "103": [], "self": DRIVER}
    monkeypatch.setattr(drill, "PROC", fake_proc(tmp_path, processes))
    assert drill.job_processes() == [100, 101]


def test_the_window_is_two_whole_numbers_earliest_first() -> None:
    """the earliest and latest kill, in seconds from now."""
    assert drill.kill_window(["120", "480"]) == (120, 480)
    assert drill.kill_window(["60", "60"]) == (60, 60)


@pytest.mark.parametrize("argv", [[], ["120"], ["480", "120"], ["two", "eight"]])
def test_wrong_arguments_print_the_usage(
    argv: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    """anything but two whole numbers, earliest first, is refused before any waiting."""
    assert drill.main(argv) == 2
    assert "usage" in capsys.readouterr().err


def test_nothing_happens_when_the_job_is_not_running(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """no job, no drill: it says so and stops at once."""
    monkeypatch.setattr(drill, "PROC", fake_proc(tmp_path, {"101": ["bash"]}))
    assert drill.main(["0", "0"]) == 1
    assert "not running" in capsys.readouterr().err


def test_the_record_is_kept_beside_the_checkpoints(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """the record lands in checkpoints/drills/, never inside a stream's checkpoint."""
    monkeypatch.setenv("CHECKPOINT_DIR", str(tmp_path))
    path = drill.keep_record(["first line", "second line"])
    assert path.parent == tmp_path / "drills"
    assert path.read_text(encoding="utf-8") == "first line\nsecond line\n"


@pytest.mark.container
def test_a_process_is_killed_once_and_never_twice() -> None:
    """a running process dies at once; one that has already ended is reported, not an error."""
    process = throwaway_process()
    assert drill.kill_one(process.pid)
    assert process.wait(timeout=5) == -signal.SIGKILL
    assert not drill.kill_one(process.pid)


@pytest.mark.container
@pytest.mark.usefixtures("test_schema")
def test_an_open_write_is_seen_and_a_finished_one_is_not() -> None:
    """a transaction that has written is a batch being written; after it ends, nothing is."""
    app = "kloudkart_drill_test"
    with psycopg.connect(application_name=app) as writer:
        writer.execute(OPEN_A_WRITE)
        assert drill.wait_for_a_write(5, app)
        writer.rollback()
        assert not drill.wait_for_a_write(0.2, app)


@pytest.mark.container
@pytest.mark.usefixtures("test_schema")
def test_a_claim_counts_only_once_committed() -> None:
    """the record says whether the cut-off batch had committed before the kill."""
    write_batch([stage_row()], 0, STREAM)
    assert drill.batch_claimed(STREAM, 0)
    assert not drill.batch_claimed(STREAM, 1)


@pytest.mark.container
@pytest.mark.usefixtures("test_schema")
def test_the_drill_kills_the_job_in_the_middle_of_a_batch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """with a batch being written, the drill kills the job and records the batch it cut off."""
    monkeypatch.setenv("CHECKPOINT_DIR", str(tmp_path))
    monkeypatch.setenv("STREAM_NAME", "drill_test")
    monkeypatch.setattr(drill, "SETTLE_SECONDS", 0)
    offsets = tmp_path / "drill_test" / "offsets"
    offsets.mkdir(parents=True)
    (offsets / "7").write_text("v1\n", encoding="utf-8")
    job = throwaway_process()
    monkeypatch.setattr(drill, "PROC", fake_proc(tmp_path / "proc", {str(job.pid): DRIVER}))
    with connect() as writer:
        writer.execute(OPEN_A_WRITE)
        record, killed = drill.run_drill(0, 0)
        writer.rollback()
    assert killed
    assert job.wait(timeout=5) == -signal.SIGKILL
    assert "checkpoint then batch 7 planned, batch -1 the last finished" in record
    assert record[-1] == "batch 7 claim committed in the database: no"
