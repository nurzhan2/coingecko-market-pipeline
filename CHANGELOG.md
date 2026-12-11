# Changelog

All notable changes to this project are documented in this file.
The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.1.0] - 2026-12-11

### Fixed
- A second scrape on the same day left 301 rows for that day: a coin that had dropped out of the top 300 stayed in `market_snapshots`. `loader.load(df, conn, replace_day=False)` gained the `replace_day` flag; `loader.run()` (CLI and Airflow path) passes `replace_day=True`, so after the upsert the rows of that `snapshot_date` whose coin is not in the clean CSV are deleted in the same transaction. Still no duplicates. The Kafka consumer keeps `replace_day=False`, because it loads one day in several micro-batches. New tests `test_rescrape_same_day_replaces_the_day` and `test_default_load_keeps_other_rows_of_the_day`.

### Changed
- **Configuration has a single source of truth:** `src/config.py` (`CG_*` env vars, `.env`) now supplies the defaults for `src/scraper.py` (`ScraperConfig.from_env`: pages, headless, timeout, delay, retries, base URL, user agent), `src/cleaner.py` (`data_dir`), `app/db.py` (`db_path`) and `src/streaming/config.py` (`CG_KAFKA__*`), in addition to `loader`, `quality` and `pipeline`. Remaining module-specific overrides: `CG_PAGE_LOAD_TIMEOUT`, `CG_WAIT_TIMEOUT`, `CG_BACKOFF` (scraper), the short `KAFKA_*` names (streaming) and `COINGECKO_DB` (dashboard). See ADR-0006.
  - Side effects: `CG_MAX_RETRIES` now counts retries, so the scraper makes 4 attempts per page by default (was 3); the delay between pages is `CG_SLEEP_BETWEEN_PAGES_S` (`CG_PAGE_DELAY` is no longer read); the streaming CLIs default to a batch size of 100 (`CG_KAFKA__BATCH_SIZE`, was 500).
- The `scrape` task's `execution_timeout` is 20 minutes (was 10), longer than the scraper's own retry budget.
- **Install split:** `requirements.txt` now holds everything except Airflow and works on Windows, macOS and Linux. Airflow moved to `requirements-airflow.txt` and is installed with its official constraints file. `requirements-dev.txt` includes `requirements.txt`. `make install` installs Airflow (after checking that a constraints file exists for the venv's Python) and the dev tools; `make install-core` installs everything except Airflow.
- **CI:** Airflow is installed from `requirements-airflow.txt`, `pip check` runs after the install, `mypy` is no longer allowed to fail, a DAG import check runs `airflow dags list` / `list-import-errors`, and a new Windows job installs `requirements.txt` without Airflow, runs the tests and an offline pipeline run.
- Airflow screenshots in `docs/assets/` renamed to `airflow_2026-11-26_*.png`.
- `docs/architecture.md`, the ADRs, `docs/kafka.md`, `docs/dev-setup.md` and `sql/README_schema.md` updated to match the code.

### Added
- Readable Airflow task logs in `docs/airflow_logs/`: `2026-12-11_scheduled_run/` (the scheduler started `scheduled__2026-12-11T00:00:00+00:00` on its own; all 5 tasks succeeded), `2026-11-26_scheduled_run/` (`scrape` failed twice with browser timeouts and succeeded on attempt 3; the DAG had 4 tasks then) and `dag_test_2026-12-10.log`.
- Third daily snapshot, 2026-12-11 (`data/raw/`, `data/clean/`, `data/output.db`): the database now holds 3 days × 300 coins = 900 rows in `market_snapshots`.
- Test suite: 153 tests (`python -m pytest -q`), still without network, Chrome or a Kafka broker.

### Known limitations
- The categories scraper is implemented but Cloudflare blocks `/en/categories` in headless Chrome, and it is not wired into the DAG.
- The Kafka layer is tested only with in-memory fakes; a live run needs Docker.
- Airflow does not run natively on Windows (use WSL, Linux, macOS or Docker).

## [1.0.0] - 2026-12-10

### Added
- **Data-quality module** `src/quality.py`:
  - `check()` returns a structured report, `format_report()` renders it, and `validate()` raises on hard failures.
  - Hard rules: ≥ 200 rows, unique slug, unique rank, price > 0, required columns present.
  - Soft rules, logged as warnings: rank gaps, zero-volume share, market-cap coverage, `market_cap > fdv`, `|change_24h| > 100%`, negative values, several snapshot dates in one file.
- **CLI runner** `src/pipeline.py` (`python -m src.pipeline [--skip-scrape] [--raw] [--db] [--pages]`):
  - shared `step_*` functions used by both the CLI and the DAG;
  - a `report` step that summarises the database.
- **Run audit:**
  - every CLI run (`cli__<ts>__<uuid8>`) and DAG run (`airflow__<run_id>`) is recorded in `pipeline_runs` with status, row counts and error;
  - quality check results go to `quality_results` via `quality.to_results()`;
  - the DAG has an `on_failure_callback` that marks failed runs;
  - every log line carries the `run_id`.
- **DAG `report` task:** logs snapshots per date, total rows, the top 5 by market cap and the top 5 gainers over 24h. The DAG also gained `doc_md` and `description`.
- **Schema v2** (`sql/schema.sql`, `PRAGMA user_version = 2`):
  - `categories`, `category_snapshots` and the dated many-to-many bridge `coin_categories`;
  - audit tables `pipeline_runs` and `quality_results`;
  - indexes `idx_snapshots_date_rank`, `idx_category_snapshots_date_rank`, `idx_coin_categories_coin` and `idx_pipeline_runs_started`;
  - CHECK constraints and enum-like `IN (...)` checks.
- **Analytical views** `sql/views.sql` built on window functions: `v_latest_market`, `v_coin_daily_change` (LAG), `v_market_daily` (ROW_NUMBER + LAG), `v_category_latest` (RANK) and `v_run_history` (running success %).
- **Analytical queries** `sql/queries.sql`, Q1–Q10: top N, gainers and losers, concentration, turnover, stablecoins, FDV dilution, price buckets, rank movement, coverage, breadth.
- **Loader API** (`src/loader.py`):
  - `connect()` (foreign keys on, 30 s busy timeout);
  - `init_db()` (transactional migration, WAL, schema-version guard);
  - `load_categories()` and `run_categories()`;
  - audit helpers `start_run()`, `finish_run()` and `save_quality_results()`;
  - `python -m src.loader --init | --categories`.
- **Categories scraper** `src/categories_scraper.py`: detects column positions from the header, follows pages until no new categories appear, and writes `data/raw/categories_<date>.csv`. `cleaner.clean_categories()` and `run_categories()` clean that file.
- **Scraper hardening** (`src/scraper.py`):
  - `ScraperConfig` with env overrides (`CG_PAGES`, `CG_HEADLESS`, `CG_MAX_RETRIES`, …);
  - a `Browser` context manager;
  - `run_with_retry` (exponential backoff, restarts the driver);
  - `wait_for_cloudflare` (`CloudflareBlocked`), `scroll_to_bottom` and `wait_for_stable_count`;
  - `save_debug` (screenshot and HTML into `data/debug/`);
  - `ScrapeStats`, plus a fixed CSV column order (`RAW_COLUMNS`).
- **Kafka streaming layer** `src/streaming/`:
  - `config` (env-driven `StreamingSettings`; idempotent producer; manual-commit consumer);
  - `schemas` (pydantic `Envelope`, `MarketTick`, `DeadLetter`);
  - `producer` (key = slug, delivery reports, backpressure);
  - `consumer` (micro-batches, commit after the DB write, DLQ, graceful shutdown);
  - `admin` (idempotent topic creation: raw topic 3 partitions / 7 days, DLQ 1 partition / 30 days).
- **Analytics** `src/analytics.py`: six PNG charts and `docs/charts/summary.md` from the database.
- **Kafka infrastructure** `docker-compose.yml`: a single-node KRaft broker (`apache/kafka:4.3.2`) with topic auto-create disabled, a one-shot `kafka-init` job that creates the topics, and Kafka UI at `localhost:8085`.
- **Streamlit dashboard** `app/dashboard.py`: Plotly charts with tabs Overview / Market / Coin explorer / Categories / Pipeline & data quality, each chart showing its SQL. It sits on the read-only data layer `app/db.py` (`mode=ro`, `COINGECKO_DB`).
- **Packaging:** `requirements.txt`, `requirements-dev.txt`, `requirements-streaming.txt`, a `Makefile` (`install`, `test`, `run`, `run-offline`, `airflow`, `kafka-up`, `dashboard`, …) and a multi-stage `Dockerfile` with Chrome.
- **Central configuration** `src/config.py` (pydantic-settings, `CG_` prefix, `.env` support, validation) and `.env.example`. Used by `pipeline`, `loader` and `quality` (`CG_MIN_ROWS`, `CG_PAGES`, paths).
- **Logging setup** `src/logging_config.py`: console or JSON output, `run_id` correlation, keeps Airflow's handlers. Called by the CLI and the DAG tasks.
- **Test suite** `tests/` (153 tests as of 1.1.0): cleaner, quality, loader, pipeline, DAG structure, config, logging, and streaming (`tests/streaming/`: schemas, producer, consumer with fakes). It runs without network, Chrome or a Kafka broker.
- Tooling configuration: `pyproject.toml` (ruff, mypy, coverage), `pytest.ini`, `.pre-commit-config.yaml`, `.editorconfig`, and GitHub Actions CI `.github/workflows/ci.yml` (ruff lint and format check, mypy, pytest).
- Documentation: `docs/architecture.md`, ADRs `docs/adr/0001`–`0006`, `docs/DEFENSE.md`, and this changelog.

### Changed
- The DAG tasks are now thin wrappers over `src.pipeline.step_*`. The inline validation moved to `src/quality.py`, and the DAG has five tasks: `scrape → clean → validate → load → report`.
- The `market_snapshots` upsert changed from `INSERT OR REPLACE` to `INSERT … ON CONFLICT(coin_id, snapshot_date) DO UPDATE`, so rows are updated in place without delete+insert.
- `loader.run()` now calls `init_db()` (schema plus views in one transaction) and returns the number of rows loaded.
- `scraper.scrape()` skips a page that keeps failing instead of aborting, and raises only if no rows were collected at all.
- `pipeline.latest_raw()` only considers date-named files (`YYYY-MM-DD.csv`), so `--skip-scrape` never picks up a `categories_*.csv`.
- `.gitignore` now ignores `.pytest_cache/` and keeps `docs/charts/*.png`.

### Fixed
- The misspelled index `idx_shapshot_date` is dropped and replaced by the composite `idx_snapshots_date_rank (snapshot_date, rank)`.
- NaN and NumPy values are converted to SQL `NULL` and plain Python types before binding (`loader._py`).
- The cleaner treats empty strings in `name`/`slug` as missing, so `dropna` removes those rows.

## [0.1.0] - 2026-11-26

### Added
- `src/scraper.py`: Selenium headless-Chrome scraper for the top 300 coins (3 pages × 100) on coingecko.com.
  - Waits for the Cloudflare check and for the table rows.
  - Reads raw numbers from `data-sort` attributes.
  - Writes `data/raw/YYYY-MM-DD.csv`.
- `src/cleaner.py`: whitespace and case normalisation, numeric and datetime casting, `snapshot_date`, dropping rows without slug/price/rank or with price ≤ 0, de-duplication by slug. Writes `data/clean/YYYY-MM-DD.csv`.
- `src/loader.py` + `sql/schema.sql`: SQLite `coins` (dimension) and `market_snapshots` (fact, PK `(coin_id, snapshot_date)`) with an idempotent upsert into `data/output.db`.
- `dags/coingecko_dag.py`: Airflow 3 TaskFlow DAG `coingecko_market_pipeline` (`@daily`, `catchup=False`, `retries=2`, 10-minute scrape timeout) running `scrape → clean → validate → load`, with an inline data-quality check (≥ 200 rows, unique slug and rank, price > 0).
- Airflow run screenshots in `docs/assets/`.

### Changed
- Scraper: images disabled and `--disable-dev-shm-usage` to cut Chrome memory use.
