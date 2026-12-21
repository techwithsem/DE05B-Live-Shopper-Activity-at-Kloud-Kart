"""Small feed files for the tests of the scripts that read the landing folder."""

from __future__ import annotations

from typing import TYPE_CHECKING

from kloudkart.schema import FEED_COLUMNS

if TYPE_CHECKING:
    from pathlib import Path

HEADER = ",".join(FEED_COLUMNS)
VIEW = "e-{n},2026-12-20 10:00:{n:02d},s-{n},c-1,9001,Fashion,view,1,25.00,GHS,ios,Accra"


def write_feed_file(folder: Path, name: str, events: int, first: int = 1) -> Path:
    """Write a feed file with a header and clean view events numbered from first.

    Each file in a test needs its own range of numbers (a different first). Otherwise its
    events repeat another file's, and the sink counts them as duplicates.

    Returns:
        The path of the file written.
    """
    lines = [HEADER] + [VIEW.format(n=n) for n in range(first, first + events)]
    path = folder / name
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path
