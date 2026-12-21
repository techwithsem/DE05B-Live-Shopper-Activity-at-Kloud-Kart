"""One load-test step: drive the feed at a fixed rate, then report what the job under test did.

It runs the course's generator at a target rate, samples the CPU and memory of the container
under test every 5 s, waits for the last files to be processed, and prints the rate achieved,
the landed-to-queryable latency (jobs/latency.py) and the CPU and memory used.

Run it on the host, from the project folder, with the job under test already running:
    .venv/Scripts/python.exe tools/load_test.py <stream> <container> <rate> <minutes>
        [--flash-sale]
A 5-minute step at 79 events per second, for instance:
    .venv/Scripts/python.exe tools/load_test.py events_v3 de05b-spark-1 79 5
"""

from __future__ import annotations

import argparse
import re
import shutil

# Docker and the generator are started with fixed argument lists and never through a shell
import subprocess  # noqa: S404  # nosec B404
import sys
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
GENERATOR = ROOT / "resources Module 05" / "resources Module 5B" / "event_generator.py"
LOGS = ROOT / "logs"

# Docker breaks when c: fills up (lab 05a), so refuse to start with less free space than this
MIN_FREE_MB = 900
SAMPLE_SECONDS = 5
# The last files need a batch or two; measuring at once would leave them out
SETTLE_SECONDS = 30
CPUS = 2
MEMORY_MIB = 4096

RATE_LINE = re.compile(r"achieved .*events/s against a target of [0-9.]*")
# Docker prints memory as, for example, "1.1GiB / 4GiB"; the first number is what is used
MEMORY_USED = re.compile(r"([0-9.]+)\s*(GiB|MiB|KiB|B)\b")
MIB_PER_UNIT = {"GiB": 1024.0, "MiB": 1.0, "KiB": 1 / 1024, "B": 1 / (1024 * 1024)}


@dataclass(frozen=True)
class Step:
    """One load-test step, as given on the command line."""

    stream: str
    container: str
    rate: float
    minutes: float
    flash_sale: bool

    @property
    def name(self) -> str:
        """The step's name in log file names, for example events_v3_rate79_flash."""
        suffix = "_flash" if self.flash_sale else ""
        return f"{self.stream}_rate{self.rate:g}{suffix}"


def parse_args(argv: list[str]) -> Step:
    """Read the step from the command line."""
    parser = argparse.ArgumentParser(description="one load-test step against a running job")
    parser.add_argument("stream", help="stream name of the job under test, e.g. events_v3")
    parser.add_argument("container", help="container to sample, e.g. de05b-spark-1")
    parser.add_argument("rate", type=float, help="target events per second")
    parser.add_argument("minutes", type=float, help="how long to drive the feed")
    parser.add_argument("--flash-sale", action="store_true", help="the generator's flash sale")
    args = parser.parse_args(argv)
    return Step(args.stream, args.container, args.rate, args.minutes, args.flash_sale)


def refuse_when_disk_is_low() -> None:
    """Stop before starting when the project's drive is nearly full."""
    free_mb = shutil.disk_usage(ROOT.anchor).free // (1024 * 1024)
    if free_mb < MIN_FREE_MB:
        msg = f"only {free_mb} MB free on {ROOT.anchor}, not starting"
        raise SystemExit(msg)


def read_cohort() -> str:
    """The cohort name from .env; nothing else is taken from that file, and nothing printed."""
    for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
        key, _, value = line.partition("=")
        if key.strip() == "COHORT" and value.strip():
            return value.strip()
    msg = "COHORT is not set in .env"
    raise SystemExit(msg)


def find_docker() -> str:
    """The full path of the Docker command, so no partial path is ever run."""
    path = shutil.which("docker")
    if path is None:
        msg = "docker is not on the PATH"
        raise SystemExit(msg)
    return path


def utc_now() -> str:
    """The time now in UTC, in the form latency.py reads, e.g. 2026-12-20T15:01:00Z."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sample_stats(docker: str, container: str, stats_file: Path, stop: threading.Event) -> None:
    """Append the container's CPU and memory to stats_file every 5 s until stop is set."""
    command = [docker, "stats", "--no-stream", "--format", "{{.CPUPerc}},{{.MemUsage}}"]
    with stats_file.open("w", encoding="utf-8") as out:
        while not stop.is_set():
            result = subprocess.run(  # noqa: S603  # nosec B603
                [*command, container], capture_output=True, text=True, check=True
            )
            out.write(f"{datetime.now(timezone.utc):%H:%M:%S},{result.stdout.strip()}\n")
            out.flush()
            stop.wait(SAMPLE_SECONDS)


def run_generator(step: Step, cohort: str, log_file: Path) -> None:
    """Drive the course's generator at the step's rate; its output goes to log_file."""
    command = [
        sys.executable,
        "-u",
        str(GENERATOR),
        "--cohort",
        cohort,
        "--out",
        str(ROOT / "landing"),
        "--rate",
        f"{step.rate:g}",
        "--minutes",
        f"{step.minutes:g}",
    ]
    if step.flash_sale:
        command.append("--flash-sale")
    with log_file.open("w", encoding="utf-8") as out:
        subprocess.run(  # noqa: S603  # nosec B603
            command, stdout=out, stderr=subprocess.STDOUT, check=True
        )


def mebibytes(memory: str) -> float:
    """The memory in use from Docker's "used / limit" text, in mib."""
    found = MEMORY_USED.match(memory.strip())
    if found is None:
        msg = f"cannot read a memory value from {memory!r}"
        raise ValueError(msg)
    return float(found.group(1)) * MIB_PER_UNIT[found.group(2)]


def summarise(stats_file: Path) -> str:
    """Mean and peak CPU, in CPUs, and peak memory, from the samples taken during the step."""
    cpus: list[float] = []
    memory: list[float] = []
    for line in stats_file.read_text(encoding="utf-8").splitlines():
        _, cpu, used = line.split(",", 2)
        # Docker reports CPU as a share of one CPU: 150% is one and a half CPUs
        cpus.append(float(cpu.rstrip("%")) / 100)
        memory.append(mebibytes(used))
    if not cpus:
        msg = f"no cpu or memory samples in {stats_file}"
        raise SystemExit(msg)
    mean = sum(cpus) / len(cpus)
    return (
        f"cpu mean {mean:.2f}, peak {max(cpus):.2f} of {CPUS} cpus; "
        f"memory peak {max(memory):.0f} MiB of {MEMORY_MIB} MiB ({len(cpus)} samples)"
    )


def rate_achieved(log_file: Path) -> str:
    """The generator's own line saying which rate it reached."""
    found = RATE_LINE.search(log_file.read_text(encoding="utf-8"))
    return found.group(0) if found else f"no rate line in {log_file}"


def main(argv: list[str]) -> int:
    """Run one step and print its report."""
    step = parse_args(argv)
    refuse_when_disk_is_low()
    cohort = read_cohort()
    docker = find_docker()
    LOGS.mkdir(exist_ok=True)
    log_file = LOGS / f"load_{step.name}.log"
    stats_file = LOGS / f"load_{step.name}_stats.csv"

    stop = threading.Event()
    sampler = threading.Thread(
        target=sample_stats, args=(docker, step.container, stats_file, stop), daemon=True
    )
    sampler.start()
    try:
        since = utc_now()
        run_generator(step, cohort, log_file)
        until = utc_now()
        time.sleep(SETTLE_SECONDS)
    finally:
        stop.set()
        sampler.join()

    sys.stdout.write(f"step {step.name}: {since} to {until}, container {step.container}\n")
    sys.stdout.write(rate_achieved(log_file) + "\n")
    sys.stdout.flush()
    latency = [docker, "compose", "exec", "-T", "spark", "python3"]
    subprocess.run(  # noqa: S603  # nosec B603
        [*latency, "/opt/kloudkart/jobs/latency.py", step.stream, since, until],
        cwd=ROOT,
        check=True,
    )
    sys.stdout.write(summarise(stats_file) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
