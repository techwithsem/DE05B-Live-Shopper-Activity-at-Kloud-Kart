"""The shape of the shopper feed, exactly as the web team writes it."""

from __future__ import annotations

# The web team's files, plus the header-only canary files that time the pipeline
FILE_PATTERNS = ("events_*.csv", "canary_*.csv")
SPARK_FILE_GLOB = "{events,canary}_*.csv"

# The twelve columns of every file, in order; some files carry no header line at all
FEED_COLUMNS = (
    "event_id",
    "event_time",
    "session_id",
    "customer_id",
    "product_id",
    "category",
    "event_type",
    "quantity",
    "unit_price",
    "currency",
    "device",
    "city",
)

# A few files add an a/b test column at the end; it is kept, but nothing depends on it
EXTRA_COLUMN = "ab_variant"

# Every column is read as text, so a bad value is kept for the quarantine, not turned into null
FEED_SCHEMA_DDL = ", ".join(f"{name} STRING" for name in (*FEED_COLUMNS, EXTRA_COLUMN))

# Every spelling found in the feed, lower-cased, mapped to one name (docs/data_findings.md)
EVENT_TYPE_SPELLINGS = {
    "view": "view",
    "page_view": "view",
    "product_view": "view",
    "add_to_cart": "add_to_cart",
    "cart_add": "add_to_cart",
    "addtocart": "add_to_cart",
    "purchase": "purchase",
    # In every session, "checkout" comes after a cart add, exactly where a purchase does
    "checkout": "purchase",
}
CATEGORY_SPELLINGS = {
    "phones and accessories": "Phones and Accessories",
    "phones & accessories": "Phones and Accessories",
    "appliances": "Appliances",
    "fashion": "Fashion",
    "groceries": "Groceries",
}
