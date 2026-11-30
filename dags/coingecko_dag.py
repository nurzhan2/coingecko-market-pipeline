import logging
import sys
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import dag, task

sys.path.append(str(Path(__file__).resolve().parent.parent))


log = logging.getLogger(__name__)

DOC_MD = """
### CoinGecko market pipeline

Daily snapshot of the top 300 coins on [coingecko.com](https://www.coingecko.com).

| # | task | what it does | output |
|---|------|--------------|--------|
| 1 | `scrape` | headless Chrome (Selenium) reads 3 pages x 100 rows of the market table | `data/raw/YYYY-MM-DD.csv` |
| 2 | `clean` | trims text, upper-cases symbols, casts numbers, drops rows without slug/price/rank or with price <= 0, de-duplicates by slug, adds `snapshot_date` | `data/clean/YYYY-MM-DD.csv` |
| 3 | `validate` | `src/quality.py`: hard rules (>= 200 rows, unique slug, unique rank, price > 0) fail the run; soft rules (rank gaps, zero volume, market cap coverage, extreme moves, ...) are logged as warnings | same path |
| 4 | `load` | idempotent upsert into SQLite: `coins` by slug, `market_snapshots` by (coin_id, snapshot_date) | `data/output.db` |
| 5 | `report` | queries the database and logs snapshots per date, total rows, top 5 by market cap and top 5 gainers (24h) | task log |

Every DAG run is audited in SQLite: `pipeline_runs` (status, row counts, error) and
`quality_results` (one row per check). All task logs carry the run id.

Re-running a day is safe: the same snapshot is replaced, not duplicated.
Without Airflow: `python -m src.pipeline` (or `--skip-scrape --raw data/raw/<date>.csv`).
"""


def _audit_id(context):
    """Audit run id derived from the Airflow run id, stable across task retries."""
    return f"airflow__{context['run_id']}"


def _mark_failed(context):
    """on_failure_callback: record the failure in pipeline_runs (never raises)."""
    try:
        from src import pipeline

        pipeline.audit_finish(
            pipeline.loader.DB_PATH, _audit_id(context), "failed", error=context.get("exception")
        )
    except Exception:  # the callback must not hide the original error
        log.exception("could not record failed run")


def _ctx():
    from airflow.sdk import get_current_context

    from src.logging_config import setup_logging

    setup_logging()  # inside Airflow: only adds the run_id filter, keeps Airflow handlers
    return get_current_context()


default_args = {
    "owner": "nurzhan",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": _mark_failed,
}


@dag(
    dag_id="coingecko_market_pipeline",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 11, 26, tz="UTC"),
    catchup=False,
    default_args=default_args,
    tags=["coingecko", "selenium", "sqlite"],
    doc_md=DOC_MD,
    description="Scrape top 300 coins from CoinGecko, clean, validate and load into SQLite",
)
def coingecko_pipeline():

    @task(execution_timeout=timedelta(minutes=20))  # > scraper's own retry budget
    def scrape():
        """Scrape the CoinGecko market table into data/raw/<date>.csv."""
        from src import pipeline
        from src.logging_config import bind_run_id

        run_id = _audit_id(_ctx())
        with bind_run_id(run_id):
            pipeline.audit_start(pipeline.loader.DB_PATH, run_id, "airflow")
            return str(pipeline.step_scrape())

    @task
    def clean(raw_path):
        """Normalize and type-cast the raw CSV into data/clean/<date>.csv."""
        from src import pipeline

        return str(pipeline.step_clean(raw_path))

    @task
    def validate(clean_path):
        """Data-quality gate (src/quality.py); raises on hard failures."""
        from src import pipeline
        from src.logging_config import bind_run_id

        run_id = _audit_id(_ctx())
        with bind_run_id(run_id):
            return str(pipeline.step_validate(clean_path, pipeline.loader.DB_PATH, run_id))

    @task
    def load(clean_path):
        """Upsert the clean snapshot into data/output.db."""
        from src import pipeline

        return str(pipeline.step_load(clean_path))

    @task
    def report(db_path):
        """Log a summary of data/output.db proving the whole run landed."""
        from src import pipeline
        from src.logging_config import bind_run_id

        run_id = _audit_id(_ctx())
        with bind_run_id(run_id):
            summary = pipeline.step_report(db_path)
            pipeline.audit_finish(db_path, run_id, "success", **pipeline.day_counts(summary))
        return {
            "total_rows": summary["total_rows"],
            "latest_date": summary["latest_date"],
            "run_id": run_id,
        }

    report(load(validate(clean(scrape()))))


coingecko_dag = coingecko_pipeline()
