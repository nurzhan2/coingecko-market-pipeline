# Architecture: CoinGecko market pipeline

This document describes the code that is in the repository (version 1.1.0, see `CHANGELOG.md`).

## 1. Context

The pipeline takes a daily snapshot of the top 300 coins on coingecko.com and stores it as a history you can query.

- **Source:** `https://www.coingecko.com/?page={1..3}`, 100 rows per page. The page renders client-side and sits behind Cloudflare, so the scraper drives a real (headless) browser ([ADR-0001](adr/0001-selenium-for-js-rendered-site.md)).
- **Sink:** a SQLite file, `data/output.db`, with a star-like schema (dimension tables plus daily fact tables), analytical views, and an audit trail ([ADR-0002](adr/0002-sqlite-with-idempotent-upsert.md)).
- **Orchestration:** Airflow 3 runs a TaskFlow DAG `@daily` ([ADR-0003](adr/0003-airflow-taskflow-daily-dag.md)). The same steps run without Airflow through `python -m src.pipeline`.
- **Quality:** a gate between cleaning and loading stops the run on hard rule violations and logs soft ones as warnings ([ADR-0004](adr/0004-data-quality-gate.md)).
- **Streaming (alternative ingestion):** a Kafka topic keyed by coin slug, consumed by a consumer group that commits offsets only after the database write ([ADR-0005](adr/0005-kafka-at-least-once-with-idempotent-sink.md)).

Pattern: **ETL**. Cleaning and validation run in Python before the load, and the warehouse only receives typed, validated rows. Raw CSVs are kept on disk, so a day can be replayed (ELT-style reprocessing without a raw table).

## 2. Components

```mermaid
flowchart LR
    CG[(coingecko.com<br/>JS-rendered, Cloudflare)]

    subgraph Batch["Batch path (daily)"]
        S[src/scraper.py<br/>Selenium, headless Chrome]
        RAW[/"data/raw/YYYY-MM-DD.csv"/]
        C[src/cleaner.py<br/>normalize, cast, dedup]
        CLEAN[/"data/clean/YYYY-MM-DD.csv"/]
        Q{src/quality.py<br/>quality gate}
        L[src/loader.py<br/>init_db + upsert]
    end

    subgraph Stream["Streaming path (alternative ingestion)"]
        P[src/streaming producer<br/>key = slug]
        T[[topic coingecko.market.raw<br/>3 partitions]]
        K[consumer group sqlite-loader<br/>manual commit after DB write]
        DLQ[[topic coingecko.market.dlq]]
    end

    DB[(SQLite data/output.db<br/>tables + views)]
    V[sql/views.sql<br/>sql/queries.sql]
    A[src/analytics.py<br/>docs/charts/*.png + summary.md]
    D[app/ Streamlit dashboard<br/>read-only]

    AF([Airflow 3 DAG<br/>coingecko_market_pipeline]) -. orchestrates .-> S & C & Q & L
    CLI([python -m src.pipeline]) -. same step functions .-> S & C & Q & L

    CG --> S --> RAW --> C --> CLEAN --> Q -- pass --> L --> DB
    Q -- hard failure --> X[run fails, nothing loaded]
    S -.-> P --> T --> K --> DB
    K -- invalid message --> DLQ
    DB --> V
    DB --> A
    DB --> D
```

| Component | File(s) | State |
|---|---|---|
| Scraper | `src/scraper.py` | implemented: `Browser` context manager, per-page retry with backoff, scroll and stable-count waits, debug dumps |
| Categories scraper | `src/categories_scraper.py` → `data/raw/categories_<date>.csv` | implemented, but **not wired into the DAG or CLI** (run as `python -m src.categories_scraper`). Cloudflare blocks `/en/categories` in headless Chrome, so it does not produce data today |
| Cleaner | `src/cleaner.py` (`clean`, `clean_categories`) | implemented |
| Quality gate | `src/quality.py` | implemented |
| Loader | `src/loader.py`, `sql/schema.sql`, `sql/views.sql` | implemented |
| CLI runner | `src/pipeline.py` | implemented |
| DAG | `dags/coingecko_dag.py` | implemented |
| Streaming | `src/streaming/{config,schemas,producer,consumer,admin}.py` | implemented; tested with in-memory fakes only (a live run needs Docker) |
| Kafka infra | `docker-compose.yml` | implemented: single KRaft broker `apache/kafka:4.3.2`, one-shot `kafka-init` that creates the topics, Kafka UI on `:8085` |
| Analytics | `src/analytics.py`, `docs/charts/`, `sql/queries.sql` | implemented |
| Dashboard | `app/db.py` (read-only data access), `app/dashboard.py` (Streamlit + Plotly; tabs Overview / Market / Coin explorer / Categories / Pipeline & data quality) | implemented |
| Packaging | `requirements*.txt`, `pyproject.toml`, `Makefile`, `Dockerfile` | implemented |
| Config / logging | `src/config.py`, `.env.example`, `src/logging_config.py` | implemented. `get_settings()` (`CG_*` env vars, `.env`) is the single source of defaults for `scraper`, `cleaner`, `quality`, `loader`, `pipeline`, `app/db.py` and `streaming/config.py`; a few module-specific overrides remain ([ADR-0006](adr/0006-config-via-environment.md)). `setup_logging()` and `bind_run_id()` are used by the CLI and the DAG |
| Tests | `tests/` | 153 tests (`python -m pytest -q`); no network, Chrome or Kafka broker needed |

## 3. Data flow

| Step | Code | Input | Output | Notes |
|---|---|---|---|---|
| scrape | `pipeline.step_scrape` → `scraper.scrape`, `scraper.save_raw` | coingecko.com pages 1–3 | `data/raw/<UTC date>.csv`, 300 rows, all values as text, fixed column order `RAW_COLUMNS` | Numbers come from `td[data-sort]` (raw floats), not from the formatted text. `scraped_at` is one UTC timestamp per run. Failed attempts leave `data/debug/<label>_<ts>.png/.html`. |
| (categories) | `categories_scraper.scrape_categories` → `cleaner.run_categories` → `loader.run_categories` | `/en/categories?page=N` | `data/raw/categories_<date>.csv` → `data/clean/categories_<date>.csv` → `categories`, `category_snapshots`, `coin_categories` | Manual entry points only (not in the DAG). |
| clean | `pipeline.step_clean` → `cleaner.run` | raw CSV | `data/clean/<same name>.csv` | Collapses whitespace in `name`, upper-cases `symbol`, lower-cases `slug`, uses `to_numeric(errors="coerce")`, nullable `Int64` rank, UTC `scraped_at`, derives `snapshot_date`. Drops rows with null slug/price/rank or price ≤ 0, and dedups by slug (best rank wins). |
| validate | `pipeline.step_validate` → `quality.check`, `quality.to_results`, `loader.save_quality_results`, `quality.validate` | clean CSV | same path (pass-through) or `ValueError`; rows in `quality_results` | Hard rules fail the run; soft rules are logged as warnings. Check results are stored *before* the gate raises, so failed runs keep their evidence. |
| load | `pipeline.step_load` → `loader.run` | clean CSV | `data/output.db` | `connect` (FK on, 30 s busy timeout), then `init_db` (schema + views, WAL, `user_version=2`), then `load(df, conn, replace_day=True)` (one transaction): upsert, then delete that day's rows for coins not in the file, so a same-day re-scrape leaves exactly the new 300. |
| report | `pipeline.step_report` → `summarize` | database (read-only URI) | log block plus dict (XCom) | Fails if the database is missing or empty. |

In Airflow, steps exchange **file paths** (strings) through XCom, never data frames. The final `report` task returns `{"total_rows", "latest_date", "run_id"}`.

**Audit trail.** Every run (CLI or DAG) writes one row to `pipeline_runs` and its check results to `quality_results`; `v_run_history` makes them readable.

- **CLI** (`pipeline.run`): `run_id` is `cli__<UTC ts>__<uuid8>`. It calls `start_run` first, then `finish_run('success' | 'failed', rows_raw, rows_clean, rows_loaded, error)` in `try/except`.
- **DAG**: `run_id` is `airflow__<Airflow run_id>` (for example `airflow__scheduled__2026-12-11T00:00:00+00:00`), which stays the same across retries. `scrape` calls `start_run`, `validate` stores the quality results, `report` calls `finish_run('success', rows_raw, rows_clean, rows_loaded)` for the latest day, and `on_failure_callback` (`_mark_failed`) marks the run `failed` with the exception.
- **Logs**: every line carries the `run_id` (`logging_config.RunIdFilter`), so you can grep all lines of one run.

## 4. Data model

Source of truth: `sql/schema.sql` (schema version 2, stored in `PRAGMA user_version`). Dates are ISO-8601 `TEXT`.

```mermaid
erDiagram
    coins ||--o{ market_snapshots : "has daily"
    coins ||--o{ coin_categories : "listed in"
    categories ||--o{ category_snapshots : "has daily"
    category_snapshots ||--o{ coin_categories : "top coins that day"
    pipeline_runs ||--o{ quality_results : "checked by"

    coins {
        INTEGER id PK "surrogate"
        TEXT slug UK "natural key from URL"
        TEXT name
        TEXT symbol
    }
    market_snapshots {
        INTEGER coin_id PK,FK
        TEXT snapshot_date PK "YYYY-MM-DD"
        TEXT scraped_at
        INTEGER rank "CHECK > 0"
        REAL price "CHECK > 0"
        REAL change_1h
        REAL change_24h
        REAL change_7d
        REAL change_30d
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
        INTEGER category_id PK,FK "ON DELETE CASCADE"
        TEXT snapshot_date PK "CHECK date(x)=x"
        TEXT scraped_at
        INTEGER rank
        REAL market_cap "CHECK >= 0"
        REAL volume_24h "CHECK >= 0"
        REAL change_1h
        REAL change_24h
        REAL change_7d
        INTEGER num_coins
    }
    coin_categories {
        INTEGER category_id PK,FK
        TEXT snapshot_date PK,FK
        INTEGER coin_id PK,FK
    }
    pipeline_runs {
        TEXT run_id PK
        TEXT source "airflow | cli"
        TEXT started_at
        TEXT finished_at
        TEXT status "running | success | failed"
        INTEGER rows_raw
        INTEGER rows_clean
        INTEGER rows_loaded
        TEXT error
    }
    quality_results {
        TEXT run_id PK,FK
        TEXT check_name PK
        INTEGER passed "0/1"
        TEXT severity "error | warning | info"
        TEXT details "JSON"
    }
```

**Keys and indexes**
- The grain of `market_snapshots` is one row per coin per day, so the PK is `(coin_id, snapshot_date)`. That key is what makes loads idempotent. The PK index order matches `PARTITION BY coin_id ORDER BY snapshot_date` in `v_coin_daily_change`.
- `idx_snapshots_date_rank (snapshot_date, rank)` serves "latest day", "top N on a day" and `MAX(snapshot_date)`. It replaced the v1 index `idx_shapshot_date`, which had a typo in its name and is dropped.
- `idx_category_snapshots_date_rank`, `idx_coin_categories_coin (coin_id, snapshot_date)`, `idx_pipeline_runs_started`.
- 3NF: names and symbols live once in `coins`, and facts reference them by surrogate `id`. `coin_categories` resolves the many-to-many relationship and is dated, because category membership changes over time.

**Views** (`sql/views.sql`, re-created on every `init_db`):

| View | Technique |
|---|---|
| `v_latest_market` | latest day; `SUM(market_cap) OVER ()` for market share |
| `v_coin_daily_change` | `LAG()` over `PARTITION BY coin_id ORDER BY snapshot_date`; rank, price and market-cap deltas; `days_since_prev` shows gaps |
| `v_market_daily` | `ROW_NUMBER()` by market cap per day for a top-10 share, BTC dominance, then `LAG()` over the aggregated daily rows |
| `v_category_latest` | latest category snapshot plus tracked coins; `RANK()` by 24h change |
| `v_run_history` | audit log with duration, rows dropped, failed checks, and a running success percentage (`SUM() OVER` with the default frame) |

`sql/queries.sql` holds 10 ad-hoc analytical queries (Q1–Q10: top N, gainers and losers, concentration, turnover, stablecoins, FDV dilution, price buckets, rank movement, coverage, breadth).

## 5. Failure handling

| Failure | Mechanism | Where |
|---|---|---|
| Page load hangs | `page_load_strategy="eager"`, `set_page_load_timeout(30)` (`CG_PAGE_TIMEOUT_S`). `TimeoutException` is caught and the scraper carries on to check what loaded. | `scraper.make_driver`, `open_url` |
| Cloudflare interstitial | `wait_for_cloudflare`: `WebDriverWait(30)` (`CG_PAGE_TIMEOUT_S`) until the title no longer contains "Just a moment", otherwise raises `CloudflareBlocked` (retryable) | `scraper.wait_for_cloudflare` |
| Table not rendered or lazily hydrated | explicit wait until ≥ 100 `table tbody tr` rows; `scroll_to_bottom` one viewport at a time; `wait_for_stable_count` until the row count is unchanged 3 polls in a row | `scraper.open_url` |
| Transient browser or network error | `run_with_retry`: 4 attempts per page (first try + `CG_MAX_RETRIES=3` retries), backoff 5 s, 10 s, 20 s; restarts a dead driver; `save_debug` screenshot and HTML per failed attempt | `scraper.run_with_retry` |
| One malformed row | skipped and counted in `ScrapeStats.parse_errors` | `scraper.parse_rows` |
| Whole scrape empty | `RuntimeError`, so the Airflow task fails and is retried | `scraper.scrape` |
| Browser leak | `Browser` context manager always calls `quit()` | `scraper.Browser` |
| Transient failure of any task | Airflow `retries=2`, `retry_delay=5 min`; the `scrape` task has `execution_timeout=20 min` (longer than the scraper's own retry budget). On 2026-11-26 the scrape failed twice with browser timeouts and succeeded on the third attempt (`docs/airflow_logs/2026-11-26_scheduled_run/`) | `dags/coingecko_dag.py` |
| Bad data | quality gate raises `ValueError` before the load, so nothing bad reaches the database | `quality.validate` |
| Bad data that slips through | DB `CHECK`s (`price > 0`, `rank > 0`, enum-like `IN (...)`), `NOT NULL`, FKs (`PRAGMA foreign_keys=ON`) | `sql/schema.sql` |
| Partial write | `with conn:` (one transaction per load: commit or rollback); DDL migration wrapped in `BEGIN…COMMIT` | `loader.load`, `loader.init_db` |
| Re-run or retry of the same day | upsert on `(coin_id, snapshot_date)`, so rows are updated in place and never duplicated. The CSV/Airflow path also passes `replace_day=True`: a coin that dropped out of the top 300 since the earlier scrape is deleted from that day. The Kafka consumer keeps `replace_day=False`, because it loads one day in several micro-batches | `loader.SNAPSHOT_UPSERT`, `loader.load`, `loader.run` |
| Concurrent reader/writer | WAL journal mode; 30 s busy timeout for the writer; dashboard and report open the database read-only (`mode=ro`) | `loader.init_db`, `app/db.py`, `pipeline.summarize` |
| Newer DB than code | `init_db` refuses when `user_version > SCHEMA_VERSION` | `loader.init_db` |
| Audit | `pipeline_runs` (upsert on `run_id`, so an Airflow retry resets the row) and `quality_results` (replaced per run). Written by `pipeline.run` (CLI) and by the DAG tasks plus `on_failure_callback` (`_mark_failed`). | `src/loader.py`, `src/pipeline.py`, `dags/coingecko_dag.py` |
| Poison message (stream) | pydantic validation fails, so the message goes to `coingecko.market.dlq` with the error and original bytes; its offset is committed with the batch, so the partition never blocks | `streaming.consumer.StreamConsumer._dead_letter` |
| Consumer crash (stream) | order is validate → DB transaction → DLQ acks → commit offsets; a crash before the commit means redelivery (at-least-once), absorbed by the idempotent upsert | `streaming.consumer.process_batch`, `enable.auto.commit=False` |
| DB locked (stream) | `OperationalError` retried 3× with backoff; other errors stop the consumer without committing | `streaming.consumer._load_with_retry` |
| Producer retry duplicates | `enable.idempotence=true`, `acks=all` | `streaming.config.producer_config` |

## 6. Operations

- **Schedule:** `@daily` (cron `0 0 * * *`, UTC), `start_date=2026-11-26`, `catchup=False` (no backfill of missed days), DAG id `coingecko_market_pipeline`, tags `coingecko`, `selenium`, `sqlite`. The DAG has `doc_md` documentation that shows in the UI.
- **Airflow setup (dev machine):** Airflow 3.3.2, `AIRFLOW_HOME=~/airflow`, `LocalExecutor`, metadata DB SQLite (`~/airflow/airflow.db`). `dags_folder` must point at this repo's `dags/` (for example `AIRFLOW__CORE__DAGS_FOLDER=/home/user/coingecko-market-pipeline/dags`).
- **Logs:** Airflow task logs go to `~/airflow/logs/dag_id=coingecko_market_pipeline/run_id=<run>/task_id=<task>/attempt=<n>.log` and are also visible in the UI. Every step logs with a `[scrape]`, `[clean]`, `[validate]`, `[load]` or `[report]` prefix, row counts in and out, and the full quality report. The CLI logs to stderr through `logging_config.setup_logging()`. The format is `%(asctime)s %(levelname)-8s [%(run_id)s] %(name)s: %(message)s`, or one JSON object per line with `CG_LOG_JSON=true`. Inside Airflow, `setup_logging()` only adds the `run_id` filter and keeps Airflow's handlers, so logs stay in the UI.
- **Evidence of real runs:** readable copies of the task logs are in `docs/airflow_logs/`: `2026-12-11_scheduled_run/` (run `scheduled__2026-12-11T00:00:00+00:00`, started by the scheduler, all 5 tasks succeeded), `2026-11-26_scheduled_run/` (4 tasks at that time; `scrape` failed twice with browser timeouts and succeeded on attempt 3) and `dag_test_2026-12-10.log`. Screenshots of the 2026-11-26 run are in `docs/assets/`. The database holds 3 daily snapshots (2026-11-26, 2026-12-10, 2026-12-11), 300 coins each, 900 rows in `market_snapshots`.
- **Run history:** `sqlite3 -header -column data/output.db "SELECT * FROM v_run_history;"`, or the "Pipeline & data quality" tab of the dashboard.
- **Manual run:** `python -m src.pipeline [--skip-scrape] [--raw PATH] [--db PATH] [--pages N]`. Exit code 1 on `ValueError` or `FileNotFoundError`.
- **Other entry points:** `python -m src.loader --init [db]`, `python -m src.loader --categories <csv>`, `python -m src.quality <clean.csv>`, `python -m src.categories_scraper`, `python -m src.analytics [--db] [--out]`, `sqlite3 -header -column data/output.db < sql/queries.sql`.
- **Dashboard:** `streamlit run app/dashboard.py` (`make dashboard`). It opens the database read-only at `CG_DB_PATH`; `COINGECKO_DB` is still accepted as a dashboard-only override.
- **Streaming:** `docker compose up -d` (`make kafka-up`; Kafka UI at http://localhost:8085), `python -m src.streaming.admin` (create topics), `python -m src.streaming.producer --from-csv data/raw/<date>.csv | --scrape`, `python -m src.streaming.consumer [--idle-timeout S] [--max-messages N] [--db PATH]`. Defaults come from `CG_KAFKA__*` (`src/config.py`); the short `KAFKA_*` names override them (`src/streaming/config.py`, see `docs/kafka.md`).
- **Configuration:** `CG_*` environment variables or a `.env` file, see `.env.example` and [ADR-0006](adr/0006-config-via-environment.md).
- **Tests:** `python -m pytest -q` (`pytest.ini`: `testpaths=tests`, `pythonpath=.`), 153 tests. They never launch Chrome, touch the network or need a Kafka broker. DAG tests are skipped if Airflow is not installed.
- **Platform:** Airflow does not run natively on Windows; use WSL, Linux, macOS or Docker. The CLI, tests and dashboard run anywhere Python 3.12+ runs.

## 7. Trade-offs and what changes at scale

| Today | Why it is fine here | At scale |
|---|---|---|
| Selenium scraping of HTML | no API key; the course goal is dynamic-content scraping | Use the official CoinGecko API (Pro), with contract tests on the payload. Keep Selenium only as a fallback. |
| SQLite single file | zero ops, 300 rows/day (~110k rows/year), transactional DDL, window functions | PostgreSQL (`INSERT … ON CONFLICT` is the same SQL), partitioning by `snapshot_date`, BRIN or B-tree on date, a read replica for dashboards |
| CSV on local disk as the raw layer | lets you replay a day | Object storage (S3/GCS/MinIO) with Parquet, `raw/` → `clean/` → `curated/` zones, date-partitioned paths, lifecycle rules |
| Hand-written checks in `quality.py` | explicit, testable, no dependencies | Great Expectations or Soda suites, with results stored next to `quality_results` and alerting on failures |
| Airflow LocalExecutor, file paths in XCom | single machine | KubernetesExecutor (pod per task; Chrome isolated in its own image), remote logging to object storage, XCom backend on object storage, SLAs and alerts via `on_failure_callback` |
| Kafka single broker, RF=1 | local demo | 3+ brokers, RF=3, `min.insync.replicas=2`, Schema Registry (Avro/Protobuf) instead of JSON plus pydantic, consumer lag monitoring |
| Daily snapshot grain | matches the course scope | Intraday grain (`snapshot_ts`) and SCD2 for coin metadata if renames matter |
