-- Drill 2, 20 Dec 2026: Nana asked for the scoreboard per device as well as per category,
-- and for the units bought, not only the number of purchases. The old table cannot hold
-- that shape, so the live scoreboard moved here. The rule is in kloudkart/scoreboard.py.
-- The scoreboard table (001) and scoreboard_v2 keep the old shape and stopped moving at the switch.
CREATE TABLE IF NOT EXISTS scoreboard_v3 (
    event_minute timestamptz NOT NULL,
    category text NOT NULL,
    device text NOT NULL,
    view_count bigint NOT NULL DEFAULT 0,
    cart_add_count bigint NOT NULL DEFAULT 0,
    purchase_count bigint NOT NULL DEFAULT 0,
    units_purchased bigint NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (event_minute, category, device)
);
