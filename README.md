# CoinGecko Market Pipeline

[![CI](https://github.com/nurzhan2/coingecko-market-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/nurzhan2/coingecko-market-pipeline/actions/workflows/ci.yml)

Final project for **Data Collection and Preparation** (KBTU) — Nurzhan Kalmurat, individual project.

A data pipeline **from a website to a database**: it scrapes the JavaScript-rendered market
table of [coingecko.com](https://www.coingecko.com) with Selenium, cleans and validates the
data with pandas, stores it in a SQLite table, and runs once a day with Apache Airflow.

```mermaid
flowchart LR
    W[coingecko.com<br/>JS table + Cloudflare] -->|Selenium, headless Chrome| R[data/raw/DATE.csv]
    R -->|pandas| C[data/clean/DATE.csv]
    C --> Q{quality gate<br/>≥ 200 rows, unique,<br/>price > 0}
    Q -->|pass| DB[(SQLite<br/>data/output.db)]
    Q -->|fail| X[run stops]
    A[Apache Airflow @daily<br/>scrape → clean → validate → load → report] -.orchestrates.-> R
```

## Assignment requirements → where they are met

| Requirement | Where |
|---|---|
| Dynamic (JavaScript-rendered) website | coingecko.com — the market table is built by JavaScript and protected by a Cloudflare check ([why](#website)) |
| Scraping with Selenium / Playwright | [`src/scraper.py`](src/scraper.py) — Selenium + headless Chrome, explicit waits, scrolling |
| Proper handling of dynamic content | wait for the Cloudflare check, `WebDriverWait` until 100 rows are rendered, scroll for lazy rows, retries with backoff |
| Cleaning: duplicates, missing values, text normalization, type conversions | [`src/cleaner.py`](src/cleaner.py) |
| ≥ 200 records after cleaning | 300 coins per day; enforced by [`src/quality.py`](src/quality.py) (the run fails below 200) |
| SQLite3 database with a clear schema | [`sql/schema.sql`](sql/schema.sql) → [`data/output.db`](data/output.db) |
| Insert the cleaned dataset | [`src/loader.py`](src/loader.py) — idempotent upsert, no duplicates on re-runs |
| Airflow DAG, no more than once per day | [`dags/coingecko_dag.py`](dags/coingecko_dag.py) — `schedule="@daily"`, `catchup=False` |
| DAG includes scraping → cleaning → loading | tasks `scrape → clean → validate → load → report` |
| Logging and retries | every task logs rows in/out and file paths; `retries=2`, `retry_delay=5 min` |
| At least one successful run, logs prove it | [`docs/airflow_logs/`](docs/airflow_logs/) and screenshots in [`docs/assets/`](docs/assets/) ([details](#proof-that-the-pipeline-ran)) |
| Table creation script | [`sql/schema.sql`](sql/schema.sql) (applied by `src/loader.py`) |
| Report and slides | [`docs/report/`](docs/report/), [`docs/slides/`](docs/slides/) |

## Website

**CoinGecko** lists the prices of thousands of cryptocurrencies. The market table is rendered
in the browser by JavaScript, split into pages of 100 coins (`?page=N`) and protected by a
Cloudflare check, so a plain `requests` call returns no table. The pipeline collects the
**top 300 coins every day** (3 pages): rank, name, symbol, slug, price, 1h / 24h / 7d / 30d
change, 24h volume, market cap and fully diluted valuation (FDV).

## Quick start — 5 minutes, any OS, no Airflow

The repository already contains real scraped data, so the pipeline and the tests run without
Chrome or internet. Requires **Python 3.12+**.

```bash
git clone https://github.com/nurzhan2/coingecko-market-pipeline.git
cd coingecko-market-pipeline
python -m venv venv
source venv/bin/activate            # Windows: venv\Scripts\activate
pip install -r requirements.txt

python -m pytest -q                 # all tests (the Airflow DAG test is skipped if Airflow is not installed)
python -m src.pipeline --skip-scrape --raw data/raw/2026-12-11.csv   # clean -> validate -> load -> report
```

Expected end of the pipeline output:

```
[validate] passed
[load] done: market_snapshots 900 -> 900 rows (0 new, 300 updated in place)
PIPELINE REPORT ...
snapshots per date (3 dates):
  2026-11-26: 300 rows
  2026-12-10: 300 rows
  2026-12-11: 300 rows
pipeline finished successfully
```

`0 new` shows that loading the same day again does not create duplicates.

### Look at the SQLite table

```bash
sqlite3 -header -column data/output.db "SELECT snapshot_date, COUNT(*) AS coins FROM market_snapshots GROUP BY snapshot_date;"
sqlite3 -header -column data/output.db "SELECT rank, name, symbol, ROUND(price, 2) AS price FROM v_latest_market ORDER BY rank LIMIT 10;"
```

(No `sqlite3` CLI? `python -c "import sqlite3; print(sqlite3.connect('data/output.db').execute('SELECT * FROM v_latest_market LIMIT 5').fetchall())"`)

## Run the scraping

Needs Google Chrome installed (Selenium downloads the matching driver automatically).

```bash
python -m src.scraper                           # 3 pages -> data/raw/YYYY-MM-DD.csv (~2-3 min)
CG_PAGES=1 CG_HEADLESS=0 python -m src.scraper  # 1 page with a visible browser window
python -m src.pipeline                          # scrape + clean + validate + load + report
```

On Windows PowerShell set variables like this: `$env:CG_PAGES=1; $env:CG_HEADLESS=0; python -m src.scraper`.

## Run Airflow

Apache Airflow runs on **Linux, macOS or WSL** (not natively on Windows). Install it with its
official constraints file, then the project requirements:

```bash
PY=$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')
pip install -r requirements-airflow.txt \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.3.2/constraints-${PY}.txt"
pip install -r requirements.txt

export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
airflow standalone
```

(`make install` and `make airflow` do the same. Without `make`: the commands above.)

Open http://localhost:8080 — user `admin`, the password is printed in the terminal and saved in
`~/airflow/simple_auth_manager_passwords.json.generated`. Open the DAG
**`coingecko_market_pipeline`** and press **Trigger**. The five tasks turn green in about
3 minutes; the log of the `report` task shows the database summary.

To check the DAG without starting the web server:

```bash
airflow db migrate                               # once, creates Airflow's metadata database
airflow dags list --local | grep coingecko       # the DAG is found
airflow dags list-import-errors --local          # "No data found" = no errors
airflow dags test coingecko_market_pipeline      # runs all 5 tasks once in the terminal (needs Chrome + internet)
```

## Proof that the pipeline ran

| What | Where |
|---|---|
| **Automatic daily run on 2026-12-11** (scheduler, all 5 tasks succeeded) | [`docs/airflow_logs/2026-12-11_scheduled_run/`](docs/airflow_logs/2026-12-11_scheduled_run/) — one log per task |
| Run on 2026-11-26: `scrape` failed twice (browser timeout), **retry succeeded** | [`docs/airflow_logs/2026-11-26_scheduled_run/`](docs/airflow_logs/2026-11-26_scheduled_run/), screenshots below |
| Full `airflow dags test` run on 2026-12-10 | [`docs/airflow_logs/dag_test_2026-12-10.log`](docs/airflow_logs/dag_test_2026-12-10.log) |
| Every run is also recorded in the database | tables `pipeline_runs` and `quality_results` (`SELECT * FROM v_run_history;`) |

![Airflow DAG overview](docs/assets/airflow_2026-11-26_dag_overview.png)

![scrape task: attempts 1 and 2 failed, attempt 3 succeeded](docs/assets/airflow_2026-11-26_scrape_retries.png)

## Database

File: `data/output.db`. Schema: [`sql/schema.sql`](sql/schema.sql), notes:
[`sql/README_schema.md`](sql/README_schema.md).

| Table | Content |
|---|---|
| `coins` | one row per coin: `id`, `slug` (unique), `name`, `symbol` |
| `market_snapshots` | one row **per coin per day**: rank, price, 1h/24h/7d/30d change, volume, market cap, FDV. Primary key `(coin_id, snapshot_date)`, `CHECK (price > 0)` |
| `pipeline_runs`, `quality_results` | audit of every run and its data-quality checks |
| `categories`, `category_snapshots`, `coin_categories` | for the optional categories scraper (empty, see limitations) |

Loading uses `INSERT … ON CONFLICT(coin_id, snapshot_date) DO UPDATE`, so running the same day
twice updates the rows instead of duplicating them. A second scrape on the same day replaces
that day's set of coins. SQL views (`sql/views.sql`) add `v_latest_market`,
`v_coin_daily_change` (window function `LAG`), `v_market_daily`, `v_run_history`.

Current data: **3 daily snapshots** (2026-11-26, 2026-12-10, 2026-12-11), 300 coins each,
900 rows.

## Cleaning and validation

* **Cleaning** (`src/cleaner.py`): strip and collapse whitespace in names, upper-case symbols,
  lower-case slugs, convert text to numbers (`pd.to_numeric`, invalid → missing), timestamps to
  UTC, drop rows without slug / price / rank, drop `price <= 0`, remove duplicate coins (keep the
  best rank), add `snapshot_date`.
* **Validation** (`src/quality.py`): hard rules stop the run — fewer than 200 rows, duplicate
  slug or rank, non-positive price. Soft rules only log a warning — rank gaps, zero volume,
  missing market cap, 24h moves above 100 %.

## Project structure

```
├── dags/coingecko_dag.py     Airflow DAG
├── src/
│   ├── scraper.py            Selenium scraper
│   ├── cleaner.py            pandas cleaning
│   ├── quality.py            data-quality gate
│   ├── loader.py             SQLite loading (upsert)
│   ├── pipeline.py           runs all steps without Airflow (python -m src.pipeline)
│   ├── config.py             settings from CG_* environment variables (see .env.example)
│   └── ...                   analytics.py, categories_scraper.py, streaming/ (optional parts)
├── sql/                      schema.sql, views.sql, queries.sql
├── data/                     raw/ and clean/ CSV files, output.db
├── tests/                    pytest tests (no network needed)
└── docs/                     report, slides, Airflow logs and screenshots, charts, architecture
```

## Additional parts (beyond the assignment)

* **Tests**: `python -m pytest -q` — cleaning, validation, loading, the whole pipeline and the DAG
  structure; they use temporary databases and do not touch the real data or the internet.
* **Analytics**: `python -m src.analytics` builds 8 charts in [`docs/charts/`](docs/charts/);
  [`sql/queries.sql`](sql/queries.sql) has 10 analytical queries.
* **Dashboard**: `streamlit run app/dashboard.py` → http://localhost:8501.
* **Kafka streaming prototype**: [`src/streaming/`](src/streaming/), see [`docs/kafka.md`](docs/kafka.md).
* **CI**: GitHub Actions runs lint, type checks and tests on every push.

## Limitations

* The CoinGecko **categories** page keeps headless Chrome on the Cloudflare check, so
  `src/categories_scraper.py` is implemented but not part of the DAG, and the category tables are
  empty.
* The **Kafka** part is tested with in-memory fakes; a live run needs Docker (`docker compose up`).
* Airflow itself does not run natively on Windows; the rest of the project does.
