# ADR-0002: SQLite storage with an idempotent upsert on (coin_id, snapshot_date)

- **Status:** Accepted (extended on 2026-12-10: schema v2, `ON CONFLICT DO UPDATE`, views, audit tables)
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
4. **Integrity in the database:** `NOT NULL`, `CHECK(price > 0)`, `CHECK(rank > 0)`, FKs with `PRAGMA foreign_keys = ON` on every connection (`loader.connect`).
5. **Atomicity:** `with conn:` around each load (commit or rollback). `init_db` applies `schema.sql` + `views.sql` + `PRAGMA user_version = 2` inside one `BEGIN…COMMIT`. All DDL is `IF NOT EXISTS` or `DROP VIEW IF EXISTS`, so `init_db` runs on every load and doubles as the migration.
6. **Concurrency:** `journal_mode=WAL` (readers do not block the writer), 30 s busy timeout, and read-only URI connections (`mode=ro`) for the report and the dashboard.
7. **Index:** `(snapshot_date, rank)` for "latest day / top N". The PK already covers per-coin history.

## Consequences

- (+) Re-running any day is safe: row count stays the same and values are refreshed. Covered by `tests/test_loader.py::test_load_is_idempotent` and `test_run_on_real_clean_csv_is_idempotent`.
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
| `DELETE WHERE snapshot_date = ?` then `INSERT` | also idempotent, but the delete-insert window is less atomic and it loses rows for coins that disappear on the re-run. (It *is* used for the `coin_categories` bridge, where stale links must disappear.) |
| `INSERT OR REPLACE` (v1) | replaced: delete+insert semantics, new rowid, cascades |
| CSV/Parquet files only | no constraints, joins or window SQL for the course queries |
