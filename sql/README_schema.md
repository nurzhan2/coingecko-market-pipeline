# Storage layer (SQLite)

Files: `sql/schema.sql` (tables, constraints, indexes), `sql/views.sql`
(analytical views), `src/loader.py` (applies both and loads data).
Schema version: **2** (stored in the DB header, `PRAGMA user_version`).

## ER diagram

```mermaid
erDiagram
    coins ||--o{ market_snapshots : "has daily"
    coins ||--o{ coin_categories : "listed in"
    categories ||--o{ category_snapshots : "has daily"
    category_snapshots ||--o{ coin_categories : "top coins of that day"
    pipeline_runs ||--o{ quality_results : "checked by"

    coins {
        INTEGER id PK
        TEXT slug UK
        TEXT name
        TEXT symbol
    }
    market_snapshots {
        INTEGER coin_id PK,FK
        TEXT snapshot_date PK
        TEXT scraped_at
        INTEGER rank
        REAL price
        REAL change_1h_24h_7d_30d
        REAL volume_24h
        REAL market_cap
        REAL fdv
    }
    categories {
        INTEGER id PK
        TEXT slug UK
        TEXT name
    }
    category_snapshots {
        INTEGER category_id PK,FK
        TEXT snapshot_date PK
        TEXT scraped_at
        INTEGER rank
        REAL market_cap
        REAL volume_24h
        REAL change_1h_24h_7d
        INTEGER num_coins
    }
    coin_categories {
        INTEGER category_id PK,FK
        TEXT snapshot_date PK,FK
        INTEGER coin_id PK,FK
    }
    pipeline_runs {
        TEXT run_id PK
        TEXT source
        TEXT started_at
        TEXT finished_at
        TEXT status
        INTEGER rows_raw
        INTEGER rows_clean
        INTEGER rows_loaded
        TEXT error
    }
    quality_results {
        TEXT run_id PK,FK
        TEXT check_name PK
        INTEGER passed
        TEXT severity
        TEXT details
    }
```

The model is a small **star schema**: `coins` and `categories` are
dimensions (who), `market_snapshots` and `category_snapshots` are facts
(what was measured on which day), `coin_categories` is a dated many-to-many
bridge. `pipeline_runs` and `quality_results` are the operational/audit side.

## Why each table exists

| table | grain (one row per...) | why |
|---|---|---|
| `coins` | coin | Name/symbol stored once instead of in every daily row. `slug` (from the URL) is the natural key; `id` is a short surrogate key for joins. |
| `market_snapshots` | coin x day | The scraped market table. PK `(coin_id, snapshot_date)` makes loading **idempotent**: re-running a day updates, never duplicates. |
| `categories` | category | Same pattern as `coins`. |
| `category_snapshots` | category x day | Daily category metrics (market cap, volume, % changes, number of coins). |
| `coin_categories` | category x day x coin | Which tracked coins CoinGecko lists as a category's top coins that day. Dated, because membership changes. |
| `pipeline_runs` | pipeline run | Audit log: who started it (airflow/cli), when, how long, status, row counts at each stage, error text. |
| `quality_results` | run x check | Outcome of every data-quality check, so quality can be tracked over time with SQL. |

## Constraints and why

- **Primary keys on (entity, snapshot_date)** - the basis of idempotency; the
  loader uses `INSERT ... ON CONFLICT DO UPDATE` (upsert) on them.
  `loader.run()` (CLI and Airflow path) also loads with `replace_day=True`: a
  clean CSV is a complete day, so after the upsert the rows of that
  `snapshot_date` whose coin is not in the file are deleted, in the same
  transaction. A same-day re-scrape therefore leaves exactly the new 300 coins
  (a coin that dropped out of the top 300 is removed), still without
  duplicates. The Kafka consumer keeps the default `replace_day=False`,
  because it loads one day in several micro-batches.
- **UNIQUE slug** - lets the loader upsert dimensions by slug, so a renamed
  coin updates its row and keeps its `id` (history stays attached).
- **Foreign keys** - a snapshot cannot point to a non-existent coin; a bridge
  row needs both the coin and that day's category snapshot (composite FK to
  `category_snapshots(category_id, snapshot_date)`); quality results need
  their run. SQLite enforces them only with `PRAGMA foreign_keys = ON`, which
  `loader.connect()` / `loader.init_db()` set on every connection.
  `PRAGMA foreign_key_check` returns no rows on the database.
- **ON DELETE CASCADE** on the new tables - deleting a category or a run
  removes its dependent rows instead of leaving orphans.
- **CHECK** - last line of defence after `cleaner.py`/`quality.py`:
  `price > 0`, `rank > 0`, non-negative market cap/volume/counts,
  `passed IN (0,1)` (SQLite has no boolean), enums for `status`, `source`,
  `severity`, a real `YYYY-MM-DD` date in `category_snapshots`, and
  `finished_at >= started_at`. A CHECK on NULL passes, so optional metrics
  can still be missing.

## Indexes and why

| index | serves |
|---|---|
| PK of `market_snapshots` `(coin_id, snapshot_date)` | per-coin history in date order, i.e. the `LAG()` window in `v_coin_daily_change` |
| `idx_snapshots_date_rank (snapshot_date, rank)` | "latest date" (`MAX(snapshot_date)`), "all coins on a day", "top N on a day" without sorting. Replaces the v1 single-column index (leftmost-prefix rule). |
| `idx_category_snapshots_date_rank` | same for categories |
| PK of `coin_categories` `(category_id, snapshot_date, coin_id)` | coins of a category on a day; the loader's delete-then-insert refresh; FK cascade from `category_snapshots` |
| `idx_coin_categories_coin (coin_id, snapshot_date)` | categories of a coin; FK cascade from `coins` |
| `idx_pipeline_runs_started` | run history in time order |

Indexes are kept few on purpose: each one speeds reads but slows every insert.

## Views (`sql/views.sql`)

| view | what | technique |
|---|---|---|
| `v_latest_market` | newest day's market table with names and market share | subquery for `MAX(date)`, `SUM() OVER ()` |
| `v_coin_daily_change` | each coin vs its previous snapshot: price %, rank change, market cap change, gap in days | `LAG() OVER (PARTITION BY coin_id ORDER BY snapshot_date)` |
| `v_market_daily` | per day: total cap, volume, gainers vs losers, top-10 share, BTC dominance, day-over-day change | CTEs, `ROW_NUMBER()` for top 10, `GROUP BY`, `LAG()` over aggregated rows |
| `v_category_latest` | newest category snapshot + how many of its top coins we track | CTE + `LEFT JOIN`, `RANK() OVER` |
| `v_run_history` | runs with duration, dropped rows, failed checks, running success rate | `julianday()`, `ROW_NUMBER()`, running `SUM() OVER` |

All views work with one snapshot date (LAG returns NULL) or many. They are
`DROP VIEW IF EXISTS` + `CREATE VIEW`, so re-applying always installs the
current definition; views hold no data, so this is safe.

## Migration and transactions

- Every DDL statement is `IF NOT EXISTS`, so `schema.sql` is re-runnable.
  Running it on the v1 database adds the new tables/indexes and leaves the
  300 existing coins and snapshots untouched.
- `loader.init_db(conn)` runs `schema.sql` + `views.sql` + the
  `user_version` stamp inside **one** `BEGIN ... COMMIT`: SQLite DDL is
  transactional, so a broken migration rolls back completely. It refuses to
  run on a database newer than the code.
- **WAL journal mode**: readers (report task, dashboards) and the writer
  do not block each other; the setting is stored in the file.
- Every write in `loader.py` runs in `with conn:` (commit on success,
  rollback on error): a failed load leaves the database unchanged.
