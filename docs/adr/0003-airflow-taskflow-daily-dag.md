# ADR-0003: Airflow 3 TaskFlow DAG, scheduled daily

- **Status:** Accepted (refactored on 2026-12-10: tasks delegate to `src/pipeline.py`, a `report` task was added)
- **Date:** 2026-11-26
- **Implemented in:** `dags/coingecko_dag.py` (commit `26ae7bf`)

## Context

The snapshot must be taken every day without manual work. Failures must be retried and be visible, each step needs its own logs, and the order scrape → clean → validate → load must be guaranteed. The course covers Apache Airflow.

## Decision

- Use **Airflow 3** (`airflow.sdk`) with the **TaskFlow API** (`@dag`, `@task`). Dependencies come from function calls: `report(load(validate(clean(scrape()))))`.
- DAG `coingecko_market_pipeline` with:
  - `schedule="@daily"` (cron `0 0 * * *`, UTC)
  - `start_date=pendulum.datetime(2026, 11, 26, tz="UTC")`
  - `catchup=False`: missed days are not backfilled, because the source cannot return the past (a scrape always shows *now*)
  - `default_args = {owner: "nurzhan", retries: 2, retry_delay: 5 min}`
  - `scrape` task: `execution_timeout=20 min` (a hung browser must not block the slot; raised from 10 min on 2026-12-11 so it exceeds the scraper's own per-page retry budget)
  - `tags`, `description`, and `doc_md` with a table of the steps
- **Tasks are thin wrappers.** Each one imports `src.pipeline` lazily and calls `step_scrape`, `step_clean`, `step_validate`, `step_load` or `step_report`. The same functions back the CLI `python -m src.pipeline`, so both entry points behave and log the same way.
- **XCom carries only small values:** file paths as strings, and a `{total_rows, latest_date, run_id}` dict from `report`. DataFrames never go into XCom.
- **Audit:** the audit id `airflow__<Airflow run_id>` stays the same across retries.
  - `scrape` calls `start_run`.
  - `validate` stores the quality results.
  - `report` calls `finish_run('success')` with the row counts of the latest day.
  - The `on_failure_callback` (`_mark_failed`) marks the run `failed` with the exception, and never raises itself.
- **Imports are lazy** inside tasks, so DAG parsing does not import Selenium. `tests/test_dag.py::test_dag_module_importable_directly` checks this.

## Consequences

- (+) Retries, timeouts, per-task logs, run history and a graph view come for free. TaskFlow removes the `PythonOperator` and `xcom_push`/`xcom_pull` boilerplate.
- (+) Observed in practice: on 2026-11-26 `scrape` failed twice with browser timeouts and the third attempt succeeded; on 2026-12-11 the scheduler started `scheduled__2026-12-11T00:00:00+00:00` on its own and all 5 tasks succeeded. Task logs are in `docs/airflow_logs/`.
- (+) A failed `validate` stops `load` (upstream failed), so bad data never lands.
- (+) The business logic can be tested without Airflow (`tests/test_pipeline.py`). The DAG structure (5 tasks, linear order, schedule, retries, timeout) is tested in `tests/test_dag.py`.
- (−) Passing paths through XCom assumes all tasks see the same filesystem. That holds for LocalExecutor; Celery or Kubernetes would need shared or object storage.
- (−) `catchup=False` means a day with Airflow down is lost. `v_coin_daily_change.days_since_prev` makes such gaps visible.
- (−) Scrape retries re-open the browser from scratch, so a failure on page 3 re-scrapes pages 1–2.

## Alternatives considered

| Option | Why not |
|---|---|
| cron + shell script | no retries/UI/history/per-task logs, no dependency management |
| Classic `PythonOperator` + `>>` | equivalent, more boilerplate; explicit XCom pulls |
| One task doing everything | no per-step retry/logs; a load failure would re-scrape |
| Prefect / Dagster | fine tools, but Airflow is the course standard and industry default |
| `catchup=True` | backfilled runs would scrape *today's* data under past dates — wrong |
