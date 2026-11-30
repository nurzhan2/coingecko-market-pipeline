-- =============================================================================
-- Analytical queries over the CoinGecko market database (SQLite).
--
-- Tables (see sql/schema.sql):
--   coins            (id, slug, name, symbol)
--   market_snapshots (coin_id, snapshot_date, scraped_at, rank, price,
--                     change_1h, change_24h, change_7d, change_30d,
--                     volume_24h, market_cap, fdv)
--   PRIMARY KEY (coin_id, snapshot_date)  -> one row per coin per day.
--
-- Units: price / volume_24h / market_cap / fdv are in USD.
--        change_* columns are already in PERCENT (4.17 means +4.17 %, not 417 %).
--
-- Every query targets the most recent snapshot_date unless stated otherwise,
-- so the file keeps working as the Airflow DAG appends new days.
-- Requires SQLite >= 3.25 (window functions).
--
-- Run all:     sqlite3 -header -column data/output.db < sql/queries.sql
-- =============================================================================


-- -----------------------------------------------------------------------------
-- Q1. Top 10 coins by market capitalisation (latest snapshot)
--     Basic join of the dimension table (coins) with the fact table.
-- -----------------------------------------------------------------------------
WITH latest AS (SELECT MAX(snapshot_date) AS d FROM market_snapshots)
SELECT s.rank,
       c.name,
       c.symbol,
       ROUND(s.price, 4)                 AS price_usd,
       ROUND(s.market_cap / 1e9, 2)      AS market_cap_bn_usd,
       ROUND(s.volume_24h / 1e9, 2)      AS volume_24h_bn_usd,
       ROUND(s.change_24h, 2)            AS change_24h_pct,
       ROUND(s.change_7d, 2)             AS change_7d_pct
FROM market_snapshots AS s
JOIN coins            AS c ON c.id = s.coin_id
JOIN latest              ON s.snapshot_date = latest.d
WHERE s.market_cap IS NOT NULL
ORDER BY s.market_cap DESC
LIMIT 10;


-- -----------------------------------------------------------------------------
-- Q2. Top 5 gainers and top 5 losers, over 24 h and over 7 d (latest snapshot)
--     One result set: horizon x direction x position, ranked with ROW_NUMBER().
-- -----------------------------------------------------------------------------
WITH latest AS (SELECT MAX(snapshot_date) AS d FROM market_snapshots),
moves AS (
    SELECT c.name, c.symbol, s.market_cap, '24h' AS horizon, s.change_24h AS change_pct
    FROM market_snapshots s JOIN coins c ON c.id = s.coin_id JOIN latest ON s.snapshot_date = latest.d
    WHERE s.change_24h IS NOT NULL
    UNION ALL
    SELECT c.name, c.symbol, s.market_cap, '7d', s.change_7d
    FROM market_snapshots s JOIN coins c ON c.id = s.coin_id JOIN latest ON s.snapshot_date = latest.d
    WHERE s.change_7d IS NOT NULL
),
ranked AS (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY horizon ORDER BY change_pct DESC) AS gain_pos,
           ROW_NUMBER() OVER (PARTITION BY horizon ORDER BY change_pct ASC)  AS loss_pos
    FROM moves
)
SELECT horizon,
       CASE WHEN gain_pos <= 5 THEN 'gainer' ELSE 'loser' END AS direction,
       CASE WHEN gain_pos <= 5 THEN gain_pos ELSE loss_pos END AS position,
       name,
       symbol,
       ROUND(change_pct, 2)        AS change_pct,
       ROUND(market_cap / 1e6, 1)  AS market_cap_mn_usd
FROM ranked
WHERE gain_pos <= 5 OR loss_pos <= 5
ORDER BY horizon, direction, position;


-- -----------------------------------------------------------------------------
-- Q3. Market-cap concentration: share of the total held by the top 1 / 5 / 10 / 50
--     coins (latest snapshot). Shows how "top-heavy" the market is.
-- -----------------------------------------------------------------------------
WITH latest AS (SELECT MAX(snapshot_date) AS d FROM market_snapshots),
ordered AS (
    SELECT s.market_cap,
           ROW_NUMBER() OVER (ORDER BY s.market_cap DESC) AS pos
    FROM market_snapshots s JOIN latest ON s.snapshot_date = latest.d
    WHERE s.market_cap IS NOT NULL
)
SELECT COUNT(*)                                                             AS coins,
       ROUND(SUM(market_cap) / 1e12, 3)                                     AS total_market_cap_tn_usd,
       ROUND(100.0 * SUM(CASE WHEN pos <= 1  THEN market_cap END) / SUM(market_cap), 2) AS top1_share_pct,
       ROUND(100.0 * SUM(CASE WHEN pos <= 5  THEN market_cap END) / SUM(market_cap), 2) AS top5_share_pct,
       ROUND(100.0 * SUM(CASE WHEN pos <= 10 THEN market_cap END) / SUM(market_cap), 2) AS top10_share_pct,
       ROUND(100.0 * SUM(CASE WHEN pos <= 50 THEN market_cap END) / SUM(market_cap), 2) AS top50_share_pct,
       ROUND(100.0 * SUM(CASE WHEN pos >  10 THEN market_cap END) / SUM(market_cap), 2) AS rest_share_pct
FROM ordered;


-- -----------------------------------------------------------------------------
-- Q4. Turnover ratio = 24 h volume / market cap (latest snapshot), top 15.
--     A liquidity / speculation indicator: > 1 means the whole market cap
--     changed hands within a day. Coins with zero or missing volume excluded.
-- -----------------------------------------------------------------------------
WITH latest AS (SELECT MAX(snapshot_date) AS d FROM market_snapshots)
SELECT s.rank,
       c.name,
       c.symbol,
       ROUND(s.volume_24h / 1e6, 1)              AS volume_24h_mn_usd,
       ROUND(s.market_cap / 1e6, 1)              AS market_cap_mn_usd,
       ROUND(s.volume_24h / s.market_cap, 4)     AS turnover_ratio
FROM market_snapshots s
JOIN coins c ON c.id = s.coin_id
JOIN latest  ON s.snapshot_date = latest.d
WHERE s.volume_24h > 0 AND s.market_cap > 0
ORDER BY turnover_ratio DESC
LIMIT 15;


-- -----------------------------------------------------------------------------
-- Q5. Likely stablecoins (latest snapshot): price within 2 % of 1 USD and
--     almost no movement (|24h| < 0.5 %, |7d| < 1 %). Heuristic only: tokenised
--     money-market / RWA products quoted at exactly 1.00 also match.
-- -----------------------------------------------------------------------------
WITH latest AS (SELECT MAX(snapshot_date) AS d FROM market_snapshots)
SELECT s.rank,
       c.name,
       c.symbol,
       ROUND(s.price, 5)              AS price_usd,
       ROUND(s.change_24h, 4)         AS change_24h_pct,
       ROUND(s.change_7d, 4)          AS change_7d_pct,
       ROUND(s.market_cap / 1e9, 3)   AS market_cap_bn_usd
FROM market_snapshots s
JOIN coins c ON c.id = s.coin_id
JOIN latest  ON s.snapshot_date = latest.d
WHERE s.price BETWEEN 0.98 AND 1.02
  AND ABS(s.change_24h) < 0.5
  AND ABS(COALESCE(s.change_7d, 0)) < 1.0
ORDER BY s.market_cap DESC;


-- -----------------------------------------------------------------------------
-- Q6. FDV vs market cap - dilution gap (latest snapshot, top 100 by market cap).
--     FDV = price x max supply. FDV / market cap > 1 means tokens still to be
--     unlocked, and the gap in USD is the value of supply not yet circulating.
-- -----------------------------------------------------------------------------
WITH latest AS (SELECT MAX(snapshot_date) AS d FROM market_snapshots),
top100 AS (
    SELECT s.*, ROW_NUMBER() OVER (ORDER BY s.market_cap DESC) AS pos
    FROM market_snapshots s JOIN latest ON s.snapshot_date = latest.d
    WHERE s.market_cap > 0 AND s.fdv IS NOT NULL
)
SELECT t.rank,
       c.name,
       c.symbol,
       ROUND(t.market_cap / 1e9, 2)                   AS market_cap_bn_usd,
       ROUND(t.fdv / 1e9, 2)                          AS fdv_bn_usd,
       ROUND(t.fdv / t.market_cap, 2)                 AS fdv_to_mcap,
       ROUND((t.fdv - t.market_cap) / 1e9, 2)         AS dilution_gap_bn_usd,
       ROUND(100.0 * t.market_cap / t.fdv, 1)         AS circulating_pct
FROM top100 t
JOIN coins c ON c.id = t.coin_id
WHERE t.pos <= 100
  AND t.fdv > t.market_cap
ORDER BY dilution_gap_bn_usd DESC
LIMIT 15;


-- -----------------------------------------------------------------------------
-- Q7. Number of coins per price bucket (latest snapshot), with the market cap
--     each bucket represents. Ordered from cheapest to most expensive.
-- -----------------------------------------------------------------------------
WITH latest AS (SELECT MAX(snapshot_date) AS d FROM market_snapshots),
bucketed AS (
    SELECT s.market_cap,
           CASE
               WHEN s.price < 0.01   THEN 1
               WHEN s.price < 1      THEN 2
               WHEN s.price < 10     THEN 3
               WHEN s.price < 100    THEN 4
               WHEN s.price < 1000   THEN 5
               ELSE 6
           END AS bucket_order
    FROM market_snapshots s JOIN latest ON s.snapshot_date = latest.d
)
SELECT CASE bucket_order
           WHEN 1 THEN '< $0.01'
           WHEN 2 THEN '$0.01 - $1'
           WHEN 3 THEN '$1 - $10'
           WHEN 4 THEN '$10 - $100'
           WHEN 5 THEN '$100 - $1,000'
           ELSE        '>= $1,000'
       END                                   AS price_bucket,
       COUNT(*)                              AS coins,
       ROUND(SUM(market_cap) / 1e9, 1)       AS market_cap_bn_usd
FROM bucketed
GROUP BY bucket_order
ORDER BY bucket_order;


-- -----------------------------------------------------------------------------
-- Q8. Rank movement between the two latest snapshot dates.
--     Returns no rows while the database holds a single snapshot_date.
--     positions_gained > 0 means the coin climbed the ranking.
-- -----------------------------------------------------------------------------
WITH dates AS (
    SELECT snapshot_date,
           ROW_NUMBER() OVER (ORDER BY snapshot_date DESC) AS k
    FROM (SELECT DISTINCT snapshot_date FROM market_snapshots)
),
cur  AS (SELECT s.* FROM market_snapshots s JOIN dates d ON d.snapshot_date = s.snapshot_date AND d.k = 1),
prev AS (SELECT s.* FROM market_snapshots s JOIN dates d ON d.snapshot_date = s.snapshot_date AND d.k = 2)
SELECT c.name,
       c.symbol,
       prev.snapshot_date                                         AS prev_date,
       cur.snapshot_date                                          AS cur_date,
       prev.rank                                                  AS prev_rank,
       cur.rank                                                   AS cur_rank,
       prev.rank - cur.rank                                       AS positions_gained,
       ROUND(100.0 * (cur.market_cap - prev.market_cap) / prev.market_cap, 2) AS market_cap_change_pct
FROM cur
JOIN prev  ON prev.coin_id = cur.coin_id
JOIN coins c ON c.id = cur.coin_id
WHERE prev.rank <> cur.rank
ORDER BY ABS(prev.rank - cur.rank) DESC, cur.rank
LIMIT 20;


-- -----------------------------------------------------------------------------
-- Q9. Data coverage per snapshot date: row count and NULLs per nullable column,
--     plus suspicious values (zero volume, FDV below market cap).
--     A quick data-quality check to show alongside the pipeline.
-- -----------------------------------------------------------------------------
SELECT snapshot_date,
       COUNT(*)                                   AS rows_loaded,
       COUNT(DISTINCT coin_id)                    AS distinct_coins,
       MIN(scraped_at)                            AS first_scraped_at,
       SUM(change_1h  IS NULL)                    AS null_change_1h,
       SUM(change_24h IS NULL)                    AS null_change_24h,
       SUM(change_7d  IS NULL)                    AS null_change_7d,
       SUM(change_30d IS NULL)                    AS null_change_30d,
       SUM(volume_24h IS NULL)                    AS null_volume_24h,
       SUM(market_cap IS NULL)                    AS null_market_cap,
       SUM(fdv        IS NULL)                    AS null_fdv,
       SUM(volume_24h = 0)                        AS zero_volume_24h,
       SUM(fdv < market_cap * 0.99)               AS fdv_below_market_cap
FROM market_snapshots
GROUP BY snapshot_date
ORDER BY snapshot_date;


-- -----------------------------------------------------------------------------
-- Q10. Market breadth and aggregate size per snapshot date (time series).
--      One row per day: total market cap / volume, how many coins rose vs fell
--      over 24 h, and the simple vs market-cap-weighted average 24 h move.
--      Grows by one row with every DAG run.
-- -----------------------------------------------------------------------------
SELECT snapshot_date,
       COUNT(*)                                        AS coins,
       ROUND(SUM(market_cap) / 1e12, 3)                AS total_market_cap_tn_usd,
       ROUND(SUM(volume_24h) / 1e9, 1)                 AS total_volume_24h_bn_usd,
       SUM(change_24h > 0)                             AS gainers_24h,
       SUM(change_24h < 0)                             AS losers_24h,
       SUM(change_24h = 0)                             AS unchanged_24h,
       ROUND(AVG(change_24h), 2)                       AS avg_change_24h_pct,
       ROUND(SUM(change_24h * market_cap)
             / SUM(CASE WHEN change_24h IS NOT NULL THEN market_cap END), 2) AS mcap_weighted_change_24h_pct
FROM market_snapshots
WHERE market_cap IS NOT NULL
GROUP BY snapshot_date
ORDER BY snapshot_date;
