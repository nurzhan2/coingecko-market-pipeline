"""DAG structure tests. Parsing the DAG must not launch Chrome or touch the network."""

import sys
from pathlib import Path

import pytest

pytest.importorskip("airflow")

DAG_ID = "coingecko_market_pipeline"
DAGS_DIR = Path(__file__).resolve().parent.parent / "dags"
ORDER = ["scrape", "clean", "validate", "load", "report"]


@pytest.fixture(scope="module")
def dagbag():
    try:
        from airflow.dag_processing.dagbag import DagBag  # Airflow >= 3.1
    except ImportError:  # pragma: no cover
        from airflow.models.dagbag import DagBag
    return DagBag(dag_folder=str(DAGS_DIR))


@pytest.fixture(scope="module")
def dag(dagbag):
    return dagbag.dags[DAG_ID]


def test_dag_imports_without_errors(dagbag):
    assert dagbag.import_errors == {}
    assert DAG_ID in dagbag.dags


def test_dag_module_importable_directly():
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "coingecko_dag_under_test", DAGS_DIR / "coingecko_dag.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert module.coingecko_dag.dag_id == DAG_ID
    assert "src.scraper" not in sys.modules  # parsing must not pull in selenium


def test_has_five_tasks(dag):
    assert sorted(dag.task_ids) == sorted(ORDER)
    assert len(dag.tasks) == 5


def test_task_order_is_linear(dag):
    for upstream, downstream in zip(ORDER, ORDER[1:], strict=False):
        assert dag.get_task(upstream).downstream_task_ids == {downstream}
        assert dag.get_task(downstream).upstream_task_ids == {upstream}
    assert dag.get_task("scrape").upstream_task_ids == set()
    assert dag.get_task("report").downstream_task_ids == set()


def test_schedule_is_daily(dag):
    assert dag.schedule == "@daily"
    assert dag.timetable.expression == "0 0 * * *"


def test_retries_and_settings(dag):
    assert dag.default_args["retries"] == 2
    assert all(t.retries == 2 for t in dag.tasks)
    assert dag.catchup is False
    assert dag.start_date.year == 2026 and dag.start_date.month == 11 and dag.start_date.day == 26
    assert {"coingecko", "selenium", "sqlite"} <= set(dag.tags)
    assert dag.doc_md and "validate" in dag.doc_md


def test_scrape_has_timeout(dag):
    # 20 min: longer than the scraper's own retry budget (3 pages x attempts x backoff)
    assert dag.get_task("scrape").execution_timeout.total_seconds() == 1200
