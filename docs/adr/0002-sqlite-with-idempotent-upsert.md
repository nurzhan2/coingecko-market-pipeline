# ADR-0002: SQLite storage with an idempotent upsert on (coin_id, snapshot_date)

- **Status:** Accepted (extended on 2026-12-10: schema v2, `ON CONFLICT DO UPDATE`, views, audit tables; on 2026-12-11: replace-day loading for complete daily snapshots)
- **Date:** 2026-11-26
- **Implemented in:** `src/loader.py`, `sql/schema.sql` (commit `677d4e9`); v2 in `sql/schema.sql`, `sql/views.sql`

## Context

- Volume is about 300 rows per day, 1 writer (the DAG), and a few readers (report, analytics, dashboard).
- Airflow retries tasks, and people re-run days by hand. Loading the same day twice must not create duplicates. This is the core idempotency requirement.
- The analytics need SQL with joins and window functions.

## Decision

1. **SQLite file** `data/output.db`, accessed with the standard library `sqlite3` driver.
2. **Model:** dimension `coins(id PK, slug UNIQUE, name, symbol)` and fact `market_snapshots` with **PRIMARY KEY (coin_id, snapshot_date)**, which is the grain "one coin, one day". The surrogate `id` keeps the fact table compact. `slug` is the natural key, so a renamed coin keeps its id.
3. **Upsert:**
   - `coins`: `INSERT … ON CONFLICT(slug) DO UPDATE SET name, symbol`.
   - `market_snapshots`: `INSERT … VALUES ((SELECT id FROM coins WHERE slug=?), …) ON CONFLICT(coin_id, snapshot_date) DO UPDATE SET …`.
   - v1 (2026-11-26) used `INSERT OR REPLACE`. v2 switched to `ON CONFLICT DO UPDATE`, because REPLACE deletes and re-inserts the row (new rowid, fires `ON DELETE` actions) while an upsert updates it in place.
   - **Replace-day** (2026-12-11): `loader.load(df, conn, replace_day=False)`. `loader.run()`, used by the CLI and the DAG, passes `replace_day=True` because a clean CSV is a complete daily snapshot: after the upsert, rows of that `snapshot_date` whose coin is not in the file are deleted, in the same transaction. Before this, a same-day re-scrape left 301 rows (a coin that had dropped out of the top 300 stayed). The Kafka consumer keeps `replace_day=False`, because it loads one day in several micro-batches and each batch holds only part of the day.
4. **Integrity in the database:** `NOT NULL`, `CHECK(price > 0)`, `CHECK(rank > 0)`, FKs with `PRAGMA foreign_keys = ON` on every connection (`loader.connect`).
5. **Atomicity:** `with conn:` around each load (commit or rollback). `init_db` applies `schema.sql` + `views.sql` + `PRAGMA user_version = 2` inside one `BEGIN…COMMIT`. All DDL is `IF NOT EXISTS` or `DROP VIEW IF EXISTS`, so `init_db` runs on every load and doubles as the migration.
6. **Concurrency:** `journal_mode=WAL` (readers do not block the writer), 30 s busy timeout, and read-only URI connections (`mode=ro`) for the report and the dashboard.
7. **Index:** `(snapshot_date, rank)` for "latest day / top N". The PK already covers per-coin history.

## Consequences

- (+) Re-running any day is safe: no duplicates, values are refreshed, and with `replace_day=True` the day holds exactly the coins of the latest scrape. Covered by `tests/test_loader.py::test_load_is_idempotent`, `test_rescrape_same_day_replaces_the_day`, `test_default_load_keeps_other_rows_of_the_day` and `test_run_on_real_clean_csv_is_idempotent`.
- (+) Zero infrastructure, a single file to hand in, and the SQL carries over to PostgreSQL almost unchanged (`ON CONFLICT` syntax is the same).
- (+) Last write wins within a day: an intraday re-run replaces the morning numbers. This is intended, because the grain is daily.
- (−) Only one writer at a time, and the file lives on local disk. Not suitable for multi-node workers.
- (−) Intraday history is lost because of the grain. If needed, change the key to `snapshot_ts`.
- (−) A snapshot for a slug missing from `coins` would hit the `NOT NULL` on `coin_id`. Coins are always upserted first in the same transaction.

## Alternatives considered

| Option | Why not |
|---|---|
| PostgreSQL | the right choice at scale, but needs a server; overkill for 300 rows/day in a course project |
| Append-only plus dedup in views | the table grows on every retry and every query must dedup |
| `DELETE WHERE snapshot_date = ?` then `INSERT` for the whole day | also idempotent, but it deletes and re-creates every row instead of updating in place. Replace-day keeps the upsert and deletes only the coins missing from the new file. (A full delete-then-insert *is* used for the `coin_categories` bridge, where stale links must disappear.) |
| `INSERT OR REPLACE` (v1) | replaced: delete+insert semantics, new rowid, cascades |
| CSV/Parquet files only | no constraints, joins or window SQL for the course queries |
