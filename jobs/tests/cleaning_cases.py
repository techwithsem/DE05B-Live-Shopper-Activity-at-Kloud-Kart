"""one list of cleaning cases that both cleaners must pass: spark's and plain python's."""

from __future__ import annotations

from kloudkart.schema import FEED_COLUMNS

HEADER = ",".join(FEED_COLUMNS)
GOOD = "e-1,2026-12-20 10:00:00,s-1,,9001,Fashion,view,1,25.00,GHS,ios,Accra"
TEN_AM = "2026-12-20T10:00:00.000000Z"


def with_field(index: int, value: str) -> str:
    """the good line with one field swapped."""
    fields = GOOD.split(",")
    fields[index] = value
    return ",".join(fields)


# each case: a raw line, then the stage values it must produce (only the ones checked)
CASES: list[tuple[str, dict[str, str | None]]] = [
    (HEADER, {"is_header": "true", "reason": None}),
    (GOOD, {"is_header": "false", "reason": None, "event_time": TEN_AM, "city": "Accra"}),
    (with_field(1, "2026-12-20T10:00:00+00:00"), {"event_time": TEN_AM}),
    (with_field(1, "1797760800000"), {"event_time": TEN_AM}),
    (with_field(1, "20/12/2026 10:00"), {"event_time": TEN_AM}),
    (with_field(1, ""), {"reason": "bad_event_time"}),
    (with_field(1, "0000-00-00 00:00:00"), {"reason": "bad_event_time"}),
    (with_field(1, "not_a_date"), {"reason": "bad_event_time"}),
    (with_field(1, "2026-13-45 99:99:99"), {"reason": "bad_event_time"}),
    (with_field(6, "PAGE_VIEW"), {"event_type": "view", "reason": None}),
    (with_field(6, "AddToCart"), {"event_type": "add_to_cart"}),
    (with_field(6, "checkout"), {"event_type": "purchase"}),
    (with_field(5, "Groceries "), {"category": "Groceries"}),
    (with_field(5, "phones & accessories"), {"category": "Phones and Accessories"}),
    (with_field(8, "N/A"), {"unit_price": None, "reason": None}),
    (with_field(8, "GHS 240.00"), {"unit_price": None, "reason": None}),
    (with_field(8, "1,240.00"), {"unit_price": None, "reason": None}),
    (GOOD.replace("25.00,GHS", "2500,GHp"), {"unit_price": "25.00"}),
    (GOOD.rsplit(",", 3)[0], {"reason": "cut_short"}),
    (with_field(0, ""), {"reason": "missing_event_id"}),
    (with_field(6, "wishlist"), {"reason": "unknown_event_type"}),
    (with_field(5, "Toys"), {"reason": "unknown_category"}),
    (with_field(7, "0"), {"reason": "bad_quantity"}),
    (with_field(7, "-2"), {"reason": "bad_quantity"}),
    (with_field(4, ""), {"product_id": None, "reason": None}),
    (
        GOOD.replace(",Accra", ',"Accra, Greater Accra",B'),
        {"city": "Accra", "ab_variant": "B", "reason": None},
    ),
    (with_field(1, "2026-12-20 08:00:00"), {"is_late": "true"}),
    (GOOD, {"is_late": "false"}),
]
