# CoinGecko Market Pipeline

End-to-end data pipeline **from website to database**: scrapes the JavaScript-rendered
market table of [coingecko.com](https://www.coingecko.com) with Selenium, cleans and
validates the data, loads it into SQLite and runs every day with Apache Airflow.
An optional Kafka path streams the same records through a broker into the same database.

Final project for *Data Collection and Preparation* (KBTU). Author: Nurzhan Kalmurat.

```
 CoinGecko (JS-rendered, Cloudflare)          Apache Airflow  @daily, retries=2
            │                     ┌──────────────────────────────────────────────┐
            ▼                     │ scrape ─► clean ─► validate ─► load ─► report │
  Selenium headless Chrome        └──────────────────────────────────────────────┘
            │                                  │            │          │
   data/raw/YYYY-MM-DD.csv ─► data/clean/…csv ─┘   quality gate   SQLite data/output.db
            │                                                   (tables + views + audit)
            └─► Kafka producer ─► topic (3 partitions) ─► consumer group ─┘   │
                                         └─► DLQ                              ▼
                                                       analytics charts · Streamlit dashboard
```

## Website

**CoinGecko** lists ~17 000 crypto assets. The market table is rendered by JavaScript,
paginated (`?page=N`, 100 coins per page) and protected by a Cloudflare check, so plain
`requests` + HTML parsing gets no data. The pipeline collects the **top 300 coins** per day:
rank, name, symbol, slug, price, 1h/24h/7d/30d change, 24h volume, market cap and FDV.

## What is inside

| Layer | Files | Highlights |
|---|---|---|
| Scraping | `src/scraper.py`, `src/categories_scraper.py` | headless Chrome, explicit waits, Cloudflare wait, scroll-to-bottom for lazy rows, stable-row-count check, numbers from `data-sort` attributes, per-page retries with exponential backoff, driver restart, debug screenshot + HTML on failure |
| Cleaning | `src/cleaner.py` | whitespace/text normalization, upper-case symbols, numeric coercion, timestamps to UTC, drop rows without key fields or with price ≤ 0, de-duplicate by slug keeping the best rank, `snapshot_date` |
| Data quality | `src/quality.py` | **hard rules** fail the run (≥ 200 rows, unique slug, unique rank, price > 0); **soft rules** are warnings (rank gaps, zero volume, market-cap coverage, FDV < market cap, extreme moves) |
| Storage | `sql/schema.sql`, `sql/views.sql`, `src/loader.py` | normalized schema (`coins`, `market_snapshots`, categories, `pipeline_runs`, `quality_results`), CHECK constraints, foreign keys, indexes, **idempotent upsert** on `(coin_id, snapshot_date)`, schema version via `PRAGMA user_version`, WAL; views with window functions (`LAG`, `ROW_NUMBER`) |
| Orchestration | `dags/coingecko_dag.py` | Airflow 3 TaskFlow DAG, `@daily`, `catchup=False`, 2 retries, 10-min scrape timeout, failure callback, every run audited in SQLite |
| Streaming | `src/streaming/`, `docker-compose.yml` | Kafka (KRaft) producer keyed by coin slug, consumer group with manual offset commits **after** the DB write (at-least-once + idempotent sink), dead-letter topic |
| Analytics | `sql/queries.sql`, `src/analytics.py`, `app/dashboard.py` | 10 analytical SQL queries, 8 charts in `docs/charts/`, Streamlit dashboard |
| Engineering | `src/config.py`, `src/logging_config.py`, `tests/`, `pyproject.toml`, `Makefile`, `Dockerfile`, `.github/workflows/ci.yml` | typed settings from `CG_*` env vars, structured logs with `run_id`, 150+ pytest tests, ruff + mypy, CI |

```
├── dags/coingecko_dag.py        Airflow DAG
├── src/                         scraper · cleaner · quality · loader · pipeline · analytics · config · streaming/
├── sql/                         schema.sql · views.sql · queries.sql · README_schema.md
├── app/                         Streamlit dashboard
├── tests/                       unit, integration and DAG-integrity tests
├── data/                        raw/ · clean/ · output.db   (real snapshots)
└── docs/                        architecture, ADRs, charts, Airflow screenshots and logs, report, slides
```

## Quick start

Requirements: Linux/WSL, Python 3.12+, Google Chrome (for scraping).

```bash
python -m venv venv && source venv/bin/activate
make install            # Airflow with its constraints file + runtime and dev dependencies
make test               # 150+ tests, no network needed
```

### Run the scraping

```bash
python -m src.scraper                       # scrape 3 pages -> data/raw/YYYY-MM-DD.csv
CG_PAGES=5 CG_HEADLESS=0 python -m src.scraper   # settings come from CG_* env vars (see .env.example)
```

### Run the whole pipeline without Airflow

```bash
make run                # scrape -> clean -> validate -> load -> report
make run-offline        # same, from the newest data/raw/*.csv (no Chrome)
python -m src.pipeline --skip-scrape --raw data/raw/2026-11-26.csv
```

### Run Airflow

```bash
make airflow            # airflow standalone with AIRFLOW__CORE__DAGS_FOLDER=./dags
# UI: http://localhost:8080 -> DAG "coingecko_market_pipeline" -> Trigger
```

The DAG runs once a day (`@daily`); every task logs rows in/out and paths, and the final
`report` task prints a database summary that proves the run landed. Each run is also stored in
the `pipeline_runs` table and its checks in `quality_results`.

### Kafka (optional)

```bash
make kafka-up           # docker compose: Kafka (KRaft) + Kafka UI on http://localhost:8085
python -m src.streaming.admin                       # create topics
make produce            # publish a snapshot (key = coin slug)
make consume            # consumer group -> validate -> SQLite, bad messages -> DLQ
```

### Analytics and dashboard

```bash
make analytics          # docs/charts/*.png + docs/charts/summary.md
make dashboard          # Streamlit on http://localhost:8501
sqlite3 -header -column data/output.db < sql/queries.sql
```

## Expected output

* `data/raw/YYYY-MM-DD.csv` – 300 raw rows per day
* `data/clean/YYYY-MM-DD.csv` – cleaned, typed rows (≥ 200 required, 300 in practice)
* `data/output.db` – SQLite database, one row per coin per day in `market_snapshots`

Current database: snapshots for **2026-11-26** and **2026-12-10**, 300 coins each
(600 rows, 314 distinct coins).

```sql
SELECT snapshot_date, rank, name, symbol, price, market_cap
FROM v_latest_market ORDER BY rank LIMIT 5;
```

| rank | coin | symbol | price, USD | market cap, USD |
|---:|---|---|---:|---:|
| 1 | Bitcoin | BTC | 48 530 | 976 B |
| 2 | Ethereum | ETH | 1 484 | 181 B |
| 3 | Tether | USDT | 1.00 | 172 B |
| 4 | USDC | USDC | 1.00 | 70 B |
| 5 | BNB | BNB | 450 | 59 B |

## Key design decisions

* **Idempotency.** Re-running a day replaces that day's snapshot instead of duplicating it
  (`PRIMARY KEY (coin_id, snapshot_date)` + `ON CONFLICT DO UPDATE`). This makes Airflow retries
  and Kafka redeliveries safe.
* **Quality gate before loading.** Bad data never reaches the database: hard rules stop the run,
  soft rules are logged and stored in `quality_results`.
* **Machine-readable values.** Numbers are read from the cells' `data-sort` attributes, not from
  formatted text like `$1.2B`, so no locale/unit parsing is needed.
* **One config, many entry points.** CLI, Airflow, Kafka and the dashboard share `src/config.py`.

Details: [`docs/architecture.md`](docs/architecture.md), decision records in [`docs/adr/`](docs/adr/),
schema notes in [`sql/README_schema.md`](sql/README_schema.md), Kafka in [`docs/kafka.md`](docs/kafka.md),
developer setup in [`docs/dev-setup.md`](docs/dev-setup.md).

## Limitations

* The categories page of CoinGecko keeps headless Chrome on the Cloudflare check, so
  `src/categories_scraper.py` is implemented but produces data only in a visible browser
  (`CG_HEADLESS=0`). The pipeline does not depend on it.
* The Kafka layer is covered by unit tests with in-memory fakes; a live run needs Docker.
* SQLite is a single-writer database – fine for one daily batch; at scale the same schema would
  move to PostgreSQL.
