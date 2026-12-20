"""tests for the canary file that times the pipeline end to end."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

import canary
from kloudkart.schema import FEED_COLUMNS
from kloudkart.sink import write_batch
from tests.stage_rows import STREAM, stage_row

if TYPE_CHECKING:
    from pathlib import Path


def test_canary_is_one_header_line_with_no_hidden_file_left(tmp_path: Path) -> None:
    """the canary adds no event, and the hidden file is renamed, never left behind."""
    name = canary.drop_canary(tmp_path)
    assert name.startswith("canary_")
    assert [path.name for path in tmp_path.iterdir()] == [name]
    assert (tmp_path / name).read_text(encoding="utf-8") == ",".join(FEED_COLUMNS) + "\n"


@pytest.mark.container
@pytest.mark.usefixtures("test_schema")
def test_waits_until_the_file_is_recorded(monkeypatch: pytest.MonkeyPatch) -> None:
    """a recorded file is found at once; a file never recorded gives up with none."""
    monkeypatch.setattr(canary, "GIVE_UP_SECONDS", 0.3)
    monkeypatch.setattr(canary, "POLL_SECONDS", 0.1)
    write_batch([stage_row(file_name="canary_x.csv")], 0, STREAM)
    seconds = canary.wait_until_queryable(STREAM, "canary_x.csv")
    assert seconds is not None
    assert seconds < 0.3
    assert canary.wait_until_queryable(STREAM, "canary_never.csv") is None
