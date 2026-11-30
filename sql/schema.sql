-- =====================================================================
-- CoinGecko market pipeline - storage schema (SQLite), schema version 2
-- =====================================================================
-- Rules this file follows:
--   * Re-runnable: every statement is IF NOT EXISTS (or DROP ... IF EXISTS),
--     so src/loader.py can apply it on every run. Applying it to an existing
--     database is the migration: old tables are left as they are, new tables
--     and indexes are added, no rows are touched.
--   * No BEGIN/COMMIT in here: loader.init_db() wraps this file (and
--     views.sql) in one transaction, so a migration either fully applies or
--     not at all. Tests may also executescript() this file on its own.
--   * Foreign keys: SQLite only enforces REFERENCES clauses when the
--     connection runs `PRAGMA foreign_keys = ON` (it is OFF by default and
--     cannot be switched inside a transaction). loader.connect() and
--     loader.init_db() turn it on. `PRAGMA foreign_key_check` lists any
--     orphan rows and is used in verification.
--   * Dates are TEXT in ISO-8601 ('2026-11-26', '2026-11-26T16:34:14+00:00'):
--     they sort correctly as strings and work with date()/julianday().
-- =====================================================================


-- ---------------------------------------------------------------------
-- 1. coins: one row per coin (dimension table).
--    slug is the natural key from the CoinGecko URL (/en/coins/<slug>);
--    UNIQUE lets the loader upsert by slug, so a rename updates the row
--    instead of creating a duplicate. id is a compact surrogate key that
--    the fact tables reference.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS coins(
    id      INTEGER PRIMARY KEY,
    slug    TEXT NOT NULL UNIQUE,
    name    TEXT NOT NULL,
    symbol  TEXT NOT NULL
);

-- ---------------------------------------------------------------------
-- 2. market_snapshots: one row per coin per day (fact table).
--    PRIMARY KEY (coin_id, snapshot_date) is the basis of idempotency:
--    re-loading the same day updates rows in place instead of duplicating.
--    The PK index is ordered by (coin_id, snapshot_date), which is exactly
--    the order the LAG() window in v_coin_daily_change needs.
--    CHECKs reject impossible values at the database level, as a last line
--    of defence after cleaner.py / quality.py.
--    (Columns and PK are unchanged from v1 so old databases stay valid.)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS market_snapshots(
    coin_id         INTEGER NOT NULL REFERENCES coins(id),
    snapshot_date   TEXT NOT NULL,
    scraped_at      TEXT NOT NULL,
    rank            INTEGER NOT NULL CHECK(rank > 0),
    price           REAL NOT NULL CHECK(price > 0),
    change_1h       REAL,
    change_24h      REAL,
    change_7d       REAL,
    change_30d      REAL,
    volume_24h      REAL,
    market_cap      REAL,
    fdv             REAL,
    PRIMARY KEY (coin_id, snapshot_date) -- basis of idempotency
);

-- v1 had an index with a typo in its name on snapshot_date alone. The
-- composite index below starts with snapshot_date, so it serves the same
-- "WHERE snapshot_date = ?" queries (leftmost-prefix rule) and also
-- "top N by rank on a day" without a sort. Keeping both would only slow
-- down inserts, so the old one is dropped.
DROP INDEX IF EXISTS idx_shapshot_date;
CREATE INDEX IF NOT EXISTS idx_snapshots_date_rank
    ON market_snapshots (snapshot_date, rank);


-- ---------------------------------------------------------------------
-- 3. categories: one row per CoinGecko category (dimension table),
--    same pattern as coins: surrogate id + UNIQUE natural key (slug).
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS categories(
    id      INTEGER PRIMARY KEY,
    slug    TEXT NOT NULL UNIQUE,
    name    TEXT NOT NULL
);

-- ---------------------------------------------------------------------
-- 4. category_snapshots: one row per category per day (fact table).
--    Same idempotency key idea as market_snapshots.
--    ON DELETE CASCADE: deleting a category removes its history too.
--    Metrics may be NULL (CoinGecko shows "-" for some categories);
--    a CHECK on a NULL value passes, so the CHECKs only reject wrong values.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS category_snapshots(
    category_id     INTEGER NOT NULL REFERENCES categories(id) ON DELETE CASCADE,
    snapshot_date   TEXT NOT NULL CHECK(date(snapshot_date) = snapshot_date),
    scraped_at      TEXT NOT NULL,
    rank            INTEGER CHECK(rank > 0),
    market_cap      REAL CHECK(market_cap >= 0),
    volume_24h      REAL CHECK(volume_24h >= 0),
    change_1h       REAL,
    change_24h      REAL,
    change_7d       REAL,
    num_coins       INTEGER CHECK(num_coins >= 0),
    PRIMARY KEY (category_id, snapshot_date)
);

CREATE INDEX IF NOT EXISTS idx_category_snapshots_date_rank
    ON category_snapshots (snapshot_date, rank);

-- ---------------------------------------------------------------------
-- 5. coin_categories: many-to-many bridge "coin X was a top coin of
--    category Y on day D", filled from the categories' top_coins column.
--    Dated because category membership changes over time.
--    * The composite FK to category_snapshots means a link can only exist
--      for a category snapshot that was actually loaded that day.
--    * The FK to coins means only coins we track (present in coins) are
--      linked; the loader silently skips unknown slugs.
--    * PK order (category_id, snapshot_date, coin_id) serves "coins of a
--      category on a day" and the loader's delete-then-insert refresh;
--      the extra index on coin_id serves "categories of a coin".
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS coin_categories(
    coin_id         INTEGER NOT NULL REFERENCES coins(id) ON DELETE CASCADE,
    category_id     INTEGER NOT NULL,
    snapshot_date   TEXT NOT NULL,
    PRIMARY KEY (category_id, snapshot_date, coin_id),
    FOREIGN KEY (category_id, snapshot_date)
        REFERENCES category_snapshots (category_id, snapshot_date) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_coin_categories_coin
    ON coin_categories (coin_id, snapshot_date);


-- ---------------------------------------------------------------------
-- 6. pipeline_runs: audit log, one row per pipeline execution
--    (Airflow DAG run or CLI run). Lets us answer "when did it last
--    succeed, how many rows were dropped, why did it fail" with SQL.
--    run_id is TEXT because Airflow run ids look like
--    'scheduled__2026-11-26T00:00:00+00:00'.
--    CHECK ... IN (...) works like an enum: typos in status/source fail.
--    Timestamps are UTC ISO-8601, so the string comparison
--    finished_at >= started_at is a valid time comparison.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS pipeline_runs(
    run_id          TEXT PRIMARY KEY,
    source          TEXT NOT NULL CHECK(source IN ('airflow', 'cli')),
    started_at      TEXT NOT NULL,
    finished_at     TEXT,
    status          TEXT NOT NULL DEFAULT 'running'
                        CHECK(status IN ('running', 'success', 'failed')),
    rows_raw        INTEGER CHECK(rows_raw >= 0),
    rows_clean      INTEGER CHECK(rows_clean >= 0),
    rows_loaded     INTEGER CHECK(rows_loaded >= 0),
    error           TEXT,
    CHECK(finished_at IS NULL OR finished_at >= started_at)
);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_started
    ON pipeline_runs (started_at);

-- ---------------------------------------------------------------------
-- 7. quality_results: outcome of every data-quality check of a run.
--    PK (run_id, check_name): each check is stored once per run, so
--    re-saving a run's results replaces them instead of duplicating.
--    passed is 0/1 because SQLite has no BOOLEAN type.
--    severity: 'error' = hard rule (fails the run), 'warning' = soft rule,
--    'info' = informational metric.
--    ON DELETE CASCADE: deleting a run deletes its check results.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS quality_results(
    run_id      TEXT NOT NULL REFERENCES pipeline_runs(run_id) ON DELETE CASCADE,
    check_name  TEXT NOT NULL,
    passed      INTEGER NOT NULL CHECK(passed IN (0, 1)),
    severity    TEXT NOT NULL CHECK(severity IN ('error', 'warning', 'info')),
    details     TEXT,
    PRIMARY KEY (run_id, check_name)
);
