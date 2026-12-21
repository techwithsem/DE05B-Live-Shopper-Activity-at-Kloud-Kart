"""Tests for Nana's "carts but no checkouts" view; they run in the container on PostgreSQL."""

from __future__ import annotations

import pytest

from kloudkart.db import connect

pytestmark = [pytest.mark.container, pytest.mark.usefixtures("test_schema")]

# An hour ago every category converted 40 of 100 cart adds; the last 5 minutes differ.
# Fashion is split over two devices, so the view must add devices up per category
SCOREBOARD = b"""
INSERT INTO scoreboard_v3 (event_minute, category, device, cart_add_count, purchase_count)
VALUES
    (date_trunc('minute', now()) - interval '1 hour', 'Fashion', 'ios', 60, 24),
    (date_trunc('minute', now()) - interval '1 hour', 'Fashion', 'android', 40, 16),
    (date_trunc('minute', now()) - interval '1 hour', 'Groceries', 'ios', 100, 40),
    (date_trunc('minute', now()) - interval '1 hour', 'Appliances', 'ios', 100, 40),
    (date_trunc('minute', now()) - interval '5 minutes', 'Fashion', 'ios', 20, 2),
    (date_trunc('minute', now()) - interval '5 minutes', 'Fashion', 'android', 10, 1),
    (date_trunc('minute', now()) - interval '5 minutes', 'Groceries', 'ios', 30, 12),
    (date_trunc('minute', now()) - interval '5 minutes', 'Appliances', 'ios', 10, 0)
"""

FLAGS = b"""
SELECT category, purchases_per_100_cart_adds, usual_per_100_cart_adds, carts_without_checkouts
FROM cart_to_purchase_live
ORDER BY category
"""


def test_flags_only_a_real_drop() -> None:
    """A drop to a quarter of normal is flagged; normal, or too few cart adds, is not."""
    with connect() as conn:
        conn.execute(SCOREBOARD)
        rows = {row[0]: row[1:] for row in conn.execute(FLAGS)}
    assert {name: values[2] for name, values in rows.items()} == {
        "Appliances": False,  # 0 of 10: too few cart adds to judge
        "Fashion": True,  # 10 per 100 against a usual 40: carts but no checkouts
        "Groceries": False,  # 40 per 100: normal
    }
    assert [float(value) for value in rows["Fashion"][:2]] == [10.0, 40.0]
