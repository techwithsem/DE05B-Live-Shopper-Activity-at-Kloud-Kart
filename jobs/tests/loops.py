"""A stand-in for time.sleep, so a test can run a job's endless loop a set number of times."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable


class LoopStoppedError(Exception):
    """Raised by the stand-in sleep to end a job's endless loop inside a test."""


def sleep_then_stop(pauses: int, record: list[float]) -> Callable[[float], None]:
    """A sleep that notes each pause instead of waiting, and ends the loop at the given one.

    Returns:
        The stand-in, to put in place of time.sleep.
    """

    def sleep(seconds: float) -> None:
        """Note the pause; raise once the loop has paused often enough.

        Raises:
            LoopStoppedError: The loop has paused the given number of times.
        """
        record.append(seconds)
        if len(record) >= pauses:
            msg = f"The stand-in sleep ended the loop after {pauses} pauses, as the test asked."
            raise LoopStoppedError(msg)

    return sleep
