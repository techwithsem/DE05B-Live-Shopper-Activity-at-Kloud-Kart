-- Nana's "carts but no checkouts" signal: the live cart-to-purchase rate per category,
-- next to that category's normal rate, with a flag when it drops well below normal.
-- It reads only the scoreboard (summed over devices), so it is cheap enough to refresh
-- every few seconds.
-- The job runs this file on every start; create or replace keeps it in step with the code.
CREATE OR REPLACE VIEW cart_to_purchase_live AS
WITH recent AS (
    -- The last 15 minutes of event time: long enough to hold about 100 cart adds per
    -- category on a normal day, short enough to catch a problem during a promotion
    SELECT
        category,
        sum(cart_add_count) AS cart_adds,
        sum(purchase_count) AS purchases
    FROM scoreboard_v3
    WHERE event_minute >= now() - interval '15 minutes'
    GROUP BY category
),

usual AS (
    -- The normal rate: the past 7 days, without the 15 minutes being judged
    SELECT
        category,
        sum(purchase_count)::numeric / nullif(sum(cart_add_count), 0) AS rate
    FROM scoreboard_v3
    WHERE
        event_minute >= now() - interval '7 days'
        AND event_minute < now() - interval '15 minutes'
    GROUP BY category
)

SELECT
    recent.category,
    recent.cart_adds,
    recent.purchases,
    round(100.0 * recent.purchases / nullif(recent.cart_adds, 0), 1)
        AS purchases_per_100_cart_adds,
    round(100.0 * usual.rate, 1) AS usual_per_100_cart_adds,
    -- Flag only with enough cart adds to judge, and when purchases are under half of what
    -- the usual rate predicts for this many cart adds
    coalesce(
        recent.cart_adds >= 20 AND recent.purchases < 0.5 * usual.rate * recent.cart_adds,
        false
    ) AS carts_without_checkouts
FROM recent
LEFT JOIN usual ON recent.category = usual.category;
