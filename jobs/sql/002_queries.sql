-- ready-made queries for nana and her analyst. run them all from powershell with:
--   Get-Content jobs/sql/002_queries.sql | docker compose exec -T db psql -U kloudkart -d kloudkart
-- all times are utc (ghana's time).

-- 1. the live scoreboard: the last hour, per category
SELECT
    category,
    sum(view_count) AS view_count,
    sum(cart_add_count) AS cart_add_count,
    sum(purchase_count) AS purchase_count,
    sum(units_purchased) AS units_purchased,
    round(100.0 * sum(purchase_count) / nullif(sum(cart_add_count), 0), 1)
        AS purchases_per_100_cart_adds
FROM scoreboard_v3
WHERE event_minute >= now() - interval '1 hour'
GROUP BY category
ORDER BY category;

-- 1b. the same hour per category and device (the drill 2 change)
SELECT
    category,
    device,
    sum(view_count) AS view_count,
    sum(cart_add_count) AS cart_add_count,
    sum(purchase_count) AS purchase_count,
    sum(units_purchased) AS units_purchased
FROM scoreboard_v3
WHERE event_minute >= now() - interval '1 hour'
GROUP BY category, device
ORDER BY category ASC, device ASC;

-- 2. a day's purchases for finance: how many, and the revenue that has a readable price
SELECT
    count(*) AS purchases,
    sum(quantity) AS items,
    sum(quantity * unit_price) AS revenue_cedis,
    count(*) FILTER (WHERE unit_price IS NULL) AS purchases_without_price
FROM events
WHERE
    event_type = 'purchase'
    AND event_time >= date_trunc('day', now(), 'UTC')
    AND event_time < date_trunc('day', now(), 'UTC') + interval '1 day';

-- 3. freshness: how long since the last file became queryable, and the slowest file today
SELECT
    max(committed_at) AS last_commit,
    now() - max(committed_at) AS since_last_commit,
    max(committed_at - landed_at) AS slowest_file_today
FROM processed_files
WHERE landed_at >= date_trunc('day', now(), 'UTC');

-- 4. what was rejected in the last hour, and why
SELECT
    reason,
    count(*) AS rows_rejected
FROM quarantine
WHERE quarantined_at >= now() - interval '1 hour'
GROUP BY reason
ORDER BY rows_rejected DESC;

-- 5. carts but no checkouts: the last 15 minutes against each category's usual rate.
--    carts_without_checkouts is true when purchases are under half of the usual rate.
SELECT
    category,
    cart_adds,
    purchases,
    purchases_per_100_cart_adds,
    usual_per_100_cart_adds,
    carts_without_checkouts
FROM cart_to_purchase_live
ORDER BY carts_without_checkouts DESC, category ASC;
