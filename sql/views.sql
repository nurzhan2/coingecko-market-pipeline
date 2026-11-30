-- =====================================================================
-- CoinGecko market pipeline - analytical views (SQLite >= 3.28)
-- =====================================================================
-- Views store no data, only a saved query, so they are always computed
-- from the current tables. Each view is created as DROP + CREATE (not
-- CREATE ... IF NOT EXISTS) so that re-running this file always installs
-- the latest definition; that is safe because dropping a view loses nothing.
--
-- Window functions used here (supported by SQLite since 3.25/3.28):
--   LAG(x) OVER w        value of x in the previous row of the window
--   ROW_NUMBER() / RANK() position of a row inside its window
--   SUM(x) OVER ()       total over all rows, kept next to each row
-- Unlike GROUP BY, a window function does not collapse rows: every row
-- keeps its own values and gains the computed column.
--
-- All views work with one snapshot date (LAG simply returns NULL) and with
-- any number of dates.
-- =====================================================================


-- ---------------------------------------------------------------------
-- v_latest_market: the most recent day's market table, with coin names.
-- "Latest" is the newest snapshot_date overall (not per coin), so a coin
-- that dropped out of the top 300 does not show up with stale numbers.
-- MAX(snapshot_date) is answered from idx_snapshots_date_rank.
-- market_share_pct: SUM() OVER () is the total of the same day, so every
-- row can be divided by it without a separate subquery.
-- ---------------------------------------------------------------------
DROP VIEW IF EXISTS v_latest_market;
CREATE VIEW v_latest_market AS
SELECT
    s.snapshot_date,
    s.rank,
    c.id        AS coin_id,
    c.slug,
    c.name,
    c.symbol,
    s.price,
    s.change_1h,
    s.change_24h,
    s.change_7d,
    s.change_30d,
    s.volume_24h,
    s.market_cap,
    s.fdv,
    ROUND(100.0 * s.market_cap / SUM(s.market_cap) OVER (), 4) AS market_share_pct,
    s.scraped_at
FROM market_snapshots AS s
JOIN coins AS c ON c.id = s.coin_id
WHERE s.snapshot_date = (SELECT MAX(snapshot_date) FROM market_snapshots);


-- ---------------------------------------------------------------------
-- v_coin_daily_change: each coin's snapshot next to its previous one.
-- The window is PARTITION BY coin_id ORDER BY snapshot_date, i.e. "this
-- coin's history in date order"; LAG() reads the previous row of it.
-- The PK index (coin_id, snapshot_date) already has this order.
-- "Previous" is the previous snapshot we have, which is usually yesterday;
-- days_since_prev shows gaps (missed run, coin left and re-entered top 300).
-- First snapshot of a coin -> prev_* and *_change are NULL.
-- rank_change > 0 means the coin moved UP (e.g. #12 -> #9 = +3).
-- ---------------------------------------------------------------------
DROP VIEW IF EXISTS v_coin_daily_change;
CREATE VIEW v_coin_daily_change AS
WITH lagged AS (
    SELECT
        s.*,
        LAG(s.snapshot_date) OVER w AS prev_snapshot_date,
        LAG(s.rank)          OVER w AS prev_rank,
        LAG(s.price)         OVER w AS prev_price,
        LAG(s.market_cap)    OVER w AS prev_market_cap
    FROM market_snapshots AS s
    WINDOW w AS (PARTITION BY s.coin_id ORDER BY s.snapshot_date)
)
SELECT
    l.snapshot_date,
    l.prev_snapshot_date,
    CAST(julianday(l.snapshot_date) - julianday(l.prev_snapshot_date) AS INTEGER) AS days_since_prev,
    l.coin_id,
    c.slug,
    c.name,
    c.symbol,
    l.rank,
    l.prev_rank,
    l.prev_rank - l.rank AS rank_change,
    l.price,
    l.prev_price,
    l.price - l.prev_price AS price_change,
    ROUND(100.0 * (l.price - l.prev_price) / l.prev_price, 4) AS price_change_pct,
    l.market_cap,
    l.prev_market_cap,
    l.market_cap - l.prev_market_cap AS market_cap_change,
    ROUND(100.0 * (l.market_cap - l.prev_market_cap) / NULLIF(l.prev_market_cap, 0), 4)
        AS market_cap_change_pct
FROM lagged AS l
JOIN coins AS c ON c.id = l.coin_id;


-- ---------------------------------------------------------------------
-- v_market_daily: one row per day for the whole tracked market (top N).
-- Step 1 (ranked): ROW_NUMBER() orders the coins of each day by market cap,
--   so "top 10" is computed by SQL, not trusted from the scraped rank.
--   In SQLite NULLs sort last with DESC, so coins without a market cap are
--   never counted in the top 10.
-- Step 2 (daily): GROUP BY day -> totals, gainers/losers, top-10 cap,
--   BTC cap. COUNT(CASE WHEN ... THEN 1 END) counts rows matching a
--   condition (NULL change_24h is neither gainer nor loser).
-- Step 3: LAG() over the daily rows gives the day-over-day change of the
--   total market cap (a window function applied after aggregation).
-- Note: totals cover only the coins we scrape (top 300), not all crypto.
-- ---------------------------------------------------------------------
DROP VIEW IF EXISTS v_market_daily;
CREATE VIEW v_market_daily AS
WITH ranked AS (
    SELECT
        s.snapshot_date,
        s.market_cap,
        s.volume_24h,
        s.change_24h,
        c.slug,
        ROW_NUMBER() OVER (PARTITION BY s.snapshot_date ORDER BY s.market_cap DESC) AS mcap_pos
    FROM market_snapshots AS s
    JOIN coins AS c ON c.id = s.coin_id
),
daily AS (
    SELECT
        snapshot_date,
        COUNT(*)                                          AS num_coins,
        SUM(market_cap)                                   AS total_market_cap,
        SUM(volume_24h)                                   AS total_volume_24h,
        COUNT(CASE WHEN change_24h > 0 THEN 1 END)        AS gainers_24h,
        COUNT(CASE WHEN change_24h < 0 THEN 1 END)        AS losers_24h,
        ROUND(AVG(change_24h), 4)                         AS avg_change_24h,
        SUM(CASE WHEN mcap_pos <= 10 THEN market_cap END) AS top10_market_cap,
        SUM(CASE WHEN slug = 'bitcoin' THEN market_cap END) AS btc_market_cap
    FROM ranked
    GROUP BY snapshot_date
)
SELECT
    snapshot_date,
    num_coins,
    total_market_cap,
    total_volume_24h,
    gainers_24h,
    losers_24h,
    avg_change_24h,
    ROUND(100.0 * top10_market_cap / NULLIF(total_market_cap, 0), 2) AS top10_share_pct,
    ROUND(100.0 * btc_market_cap   / NULLIF(total_market_cap, 0), 2) AS btc_dominance_pct,
    ROUND(100.0 * (total_market_cap - LAG(total_market_cap) OVER w)
                / NULLIF(LAG(total_market_cap) OVER w, 0), 4)       AS total_market_cap_change_pct
FROM daily
WINDOW w AS (ORDER BY snapshot_date);


-- ---------------------------------------------------------------------
-- v_category_latest: newest category snapshot with names, plus how many of
-- the category's listed top coins we also track (from coin_categories).
-- The bridge is pre-aggregated in a CTE and LEFT JOINed, so categories
-- without tracked coins still appear (tracked_coins = 0).
-- change_24h_rank: RANK() over the whole day = "best performing category".
-- ---------------------------------------------------------------------
DROP VIEW IF EXISTS v_category_latest;
CREATE VIEW v_category_latest AS
WITH latest AS (
    SELECT MAX(snapshot_date) AS d FROM category_snapshots
),
links AS (
    SELECT
        cc.category_id,
        COUNT(*)                       AS tracked_coins,
        GROUP_CONCAT(c.symbol, ', ')   AS tracked_symbols
    FROM coin_categories AS cc
    JOIN coins AS c ON c.id = cc.coin_id
    WHERE cc.snapshot_date = (SELECT d FROM latest)
    GROUP BY cc.category_id
)
SELECT
    cs.snapshot_date,
    cs.rank,
    cat.id      AS category_id,
    cat.slug,
    cat.name,
    cs.market_cap,
    cs.volume_24h,
    cs.change_1h,
    cs.change_24h,
    cs.change_7d,
    cs.num_coins,
    COALESCE(l.tracked_coins, 0) AS tracked_coins,
    l.tracked_symbols,
    RANK() OVER (ORDER BY cs.change_24h DESC) AS change_24h_rank,
    cs.scraped_at
FROM category_snapshots AS cs
JOIN categories AS cat ON cat.id = cs.category_id
LEFT JOIN links AS l ON l.category_id = cs.category_id
WHERE cs.snapshot_date = (SELECT d FROM latest);


-- ---------------------------------------------------------------------
-- v_run_history: the audit log made readable.
--   duration_sec    julianday() difference * 86400 seconds
--   rows_dropped    rows the cleaner removed
--   checks_*        pre-aggregated from quality_results (LEFT JOIN, so runs
--                   that failed before validation still appear)
--   run_no          ROW_NUMBER() in start order
--   running_success_pct  running window: share of successful runs up to
--                   and including this one (default frame of ORDER BY is
--                   "from the first row to the current row")
-- ---------------------------------------------------------------------
DROP VIEW IF EXISTS v_run_history;
CREATE VIEW v_run_history AS
WITH checks AS (
    SELECT
        run_id,
        COUNT(*)                                                   AS checks_total,
        COUNT(CASE WHEN passed = 0 THEN 1 END)                     AS checks_failed,
        COUNT(CASE WHEN passed = 0 AND severity = 'error' THEN 1 END) AS errors_failed
    FROM quality_results
    GROUP BY run_id
)
SELECT
    ROW_NUMBER() OVER w AS run_no,
    r.run_id,
    r.source,
    r.status,
    r.started_at,
    r.finished_at,
    ROUND((julianday(r.finished_at) - julianday(r.started_at)) * 86400, 1) AS duration_sec,
    r.rows_raw,
    r.rows_clean,
    r.rows_loaded,
    r.rows_raw - r.rows_clean        AS rows_dropped,
    COALESCE(q.checks_total, 0)      AS checks_total,
    COALESCE(q.checks_failed, 0)     AS checks_failed,
    COALESCE(q.errors_failed, 0)     AS errors_failed,
    ROUND(100.0 * SUM(CASE WHEN r.status = 'success' THEN 1 ELSE 0 END) OVER w
                / ROW_NUMBER() OVER w, 1) AS running_success_pct,
    r.error
FROM pipeline_runs AS r
LEFT JOIN checks AS q ON q.run_id = r.run_id
WINDOW w AS (ORDER BY r.started_at, r.run_id);
