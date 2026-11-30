# ADR-0004: Data-quality gate between clean and load (hard failures vs warnings)

- **Status:** Accepted (moved to `src/quality.py` and extended with soft rules on 2026-12-10)
- **Date:** 2026-11-26
- **Implemented in:** inline `validate` task in `dags/coingecko_dag.py` (commit `26ae7bf`); now `src/quality.py`

## Context

Scraping fails silently. A changed DOM, a half-rendered page or a Cloudflare page can produce a "successful" run with 0 rows, shifted columns or duplicates. Loading such data corrupts the history, and because the upsert overwrites a whole day, it can overwrite a good snapshot. Real market data is also noisy: rank gaps, zero-volume tokens and +500% pumps are normal and must not stop the pipeline.

## Decision

A dedicated `validate` step runs after `clean` and before `load`:

- `quality.check(df)` returns a JSON-friendly report (`rows`, `null_counts`, duplicates, rank range and gaps, `market_cap_share`, `failures`, `warnings`, `ok`).
- `quality.validate(path)` logs `format_report(...)`, logs each warning, and **raises `ValueError` if there is any hard failure**. In Airflow that fails the task, so `load` never runs.

**Hard rules** (fail the run, unchanged since 2026-11-26):
1. at least `MIN_ROWS` rows (default 200 out of 300 expected; configurable via `CG_MIN_ROWS`)
2. no duplicate `slug`
3. no duplicate `rank`
4. no `price <= 0`
5. (v2) required columns `rank`, `slug`, `price` must be present

**Soft rules** (warnings only): missing expected columns; null price/name/symbol; negative volume/market cap/FDV; zero-volume share above 20%; market-cap coverage below 95%; `market_cap > fdv` (1% tolerance); ranks not starting at 1, or rank gaps; `|change_24h| > 100%`; more than one `snapshot_date` in a file.

Defence in depth: the cleaner drops rows that are structurally invalid, the gate judges the batch as a whole, and the database `CHECK`/`NOT NULL`/FK constraints are the last line.

## Consequences

- (+) Bad batches never reach `data/output.db`, and the failure message lists *all* problems together (`test_all_failures_reported_together`).
- (+) Normal market anomalies do not page anyone. They are visible in the task log.
- (+) Pure functions over a DataFrame, so they are unit-tested without I/O (`tests/test_quality.py`, 11 test functions).
- (+) Check history is persisted. `pipeline.step_validate` flattens the report with `quality.to_results()` (a `hard_rules` row with severity error, one row per warning, and info metrics) and stores it with `loader.save_quality_results()` *before* the gate raises, so a failed run keeps its evidence. `v_run_history` aggregates it.
- (−) The thresholds are judgement calls. `MIN_ROWS` comes from `CG_MIN_ROWS` (default 200) via `get_settings()`. The soft thresholds (95%, 20%, 100%) are module constants.
- (−) The gate checks completeness, validity and uniqueness within one batch. It does not check accuracy against a second source, or timeliness beyond the `snapshot_date` warning.

## Alternatives considered

| Option | Why not |
|---|---|
| Great Expectations / Soda | the right tool at scale; heavy dependency and config for 4 hard and about 10 soft rules |
| Only DB constraints | catch row-level errors only; cannot express "≥ 200 rows" or "no duplicate ranks across the batch"; fail mid-transaction with an opaque message |
| Fail on every anomaly | real data would fail most days (rank gaps, pumps) |
| Quarantine bad rows and load the rest | hides systemic scraper breakage; for a snapshot, a partial day is worse than a missing day |
