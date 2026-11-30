"""Tests for src/logging_config.py: JSON format, run_id propagation, idempotency, Airflow mode."""

import io
import json
import logging

import pytest

from src.logging_config import (
    JsonFormatter,
    RunIdFilter,
    bind_run_id,
    get_run_id,
    running_in_airflow,
    setup_logging,
)


@pytest.fixture(autouse=True)
def restore_logging(monkeypatch):
    """Snapshot root handlers/level and noisy logger levels; restore afterwards."""
    monkeypatch.delenv("AIRFLOW_CTX_DAG_ID", raising=False)
    monkeypatch.delenv("AIRFLOW_CTX_DAG_RUN_ID", raising=False)
    root = logging.getLogger()
    handlers, level = list(root.handlers), root.level
    app_level = logging.getLogger("src").level
    yield
    for h in list(root.handlers):
        if h not in handlers:
            root.removeHandler(h)
    for h in handlers:
        if h not in root.handlers:
            root.addHandler(h)
        h.filters = [f for f in h.filters if not isinstance(f, RunIdFilter)]
    root.setLevel(level)
    logging.getLogger("src").setLevel(app_level)
    logging.captureWarnings(False)


def ours(root):
    return [h for h in root.handlers if getattr(h, "_cg_managed", False)]


def lines(buf):
    return [line for line in buf.getvalue().splitlines() if line]


# ---------------------------------------------------------------- JSON


def test_json_line_parses_and_has_run_id():
    buf = io.StringIO()
    setup_logging("INFO", json=True, stream=buf)
    with bind_run_id("run-42"):
        logging.getLogger("src.loader").info("loaded %d rows", 300, extra={"rows": 300})

    (line,) = lines(buf)
    rec = json.loads(line)
    assert rec["msg"] == "loaded 300 rows"
    assert rec["level"] == "INFO"
    assert rec["logger"] == "src.loader"
    assert rec["run_id"] == "run-42"
    assert rec["rows"] == 300
    assert {"ts", "level", "logger", "msg", "run_id"} <= rec.keys()


def test_json_without_bound_run_id_uses_placeholder():
    buf = io.StringIO()
    setup_logging("INFO", json=True, stream=buf)
    logging.getLogger("src.x").info("hi")
    assert json.loads(lines(buf)[0])["run_id"] == "-"


def test_json_includes_exception_and_serialises_odd_types(tmp_path):
    buf = io.StringIO()
    setup_logging("INFO", json=True, stream=buf)
    try:
        raise ValueError("boom")
    except ValueError:
        logging.getLogger("src.x").exception("failed", extra={"path": tmp_path})
    rec = json.loads(lines(buf)[0])
    assert "ValueError: boom" in rec["exc"]
    assert rec["path"] == str(tmp_path)


def test_json_formatter_standalone_without_filter():
    record = logging.LogRecord("a.b", logging.WARNING, __file__, 1, "x=%s", ("y",), None)
    with bind_run_id("r1"):
        rec = json.loads(JsonFormatter().format(record))
    assert rec == {**rec, "msg": "x=y", "level": "WARNING", "run_id": "r1"}


# --------------------------------------------------------------- run id


def test_bind_run_id_nests_and_resets():
    assert get_run_id() is None
    with bind_run_id("outer"):
        with bind_run_id("inner"):
            assert get_run_id() == "inner"
        assert get_run_id() == "outer"
    assert get_run_id() is None


def test_console_format_contains_run_id():
    buf = io.StringIO()
    setup_logging("DEBUG", json=False, stream=buf)
    with bind_run_id("abc"):
        logging.getLogger("src.cleaner").debug("cleaned")
    (line,) = lines(buf)
    assert "[abc]" in line and "src.cleaner: cleaned" in line and "DEBUG" in line


def test_run_id_falls_back_to_airflow_env(monkeypatch):
    monkeypatch.setenv("AIRFLOW_CTX_DAG_RUN_ID", "scheduled__2026-12-10")
    buf = io.StringIO()
    setup_logging("INFO", json=True, stream=buf)
    logging.getLogger("src.x").info("hi")
    assert json.loads(lines(buf)[0])["run_id"] == "scheduled__2026-12-10"


# ---------------------------------------------------------- idempotency


def test_setup_is_idempotent():
    root = logging.getLogger()
    buf = io.StringIO()
    setup_logging("INFO", json=True, stream=buf)
    setup_logging("INFO", json=True, stream=buf)
    assert len(ours(root)) == 1
    logging.getLogger("src.x").info("once")
    assert len(lines(buf)) == 1


def test_second_call_reconfigures_format_and_level():
    first, second = io.StringIO(), io.StringIO()
    setup_logging("INFO", json=True, stream=first)
    setup_logging("WARNING", json=False, stream=second)
    log = logging.getLogger("src.x")
    log.info("dropped")
    log.warning("kept")
    assert lines(first) == []
    (line,) = lines(second)
    assert "kept" in line and not line.startswith("{")


def test_foreign_handlers_are_preserved():
    root = logging.getLogger()
    foreign = logging.NullHandler()
    root.addHandler(foreign)
    setup_logging("INFO", json=False, stream=io.StringIO())
    setup_logging("INFO", json=False, stream=io.StringIO())
    assert foreign in root.handlers


def test_noisy_loggers_quieted():
    setup_logging("DEBUG", json=False, stream=io.StringIO())
    for name in ("selenium", "urllib3", "kafka"):
        assert logging.getLogger(name).level == logging.WARNING


def test_defaults_come_from_settings(monkeypatch):
    from src.config import clear_settings_cache

    monkeypatch.setenv("CG_LOG_LEVEL", "error")
    monkeypatch.setenv("CG_LOG_JSON", "true")
    clear_settings_cache()
    try:
        buf = io.StringIO()
        setup_logging(stream=buf)
        assert logging.getLogger().level == logging.ERROR
        logging.getLogger("src.x").error("e")
        assert json.loads(lines(buf)[0])["msg"] == "e"
    finally:
        clear_settings_cache()


def test_unknown_level_rejected():
    with pytest.raises(ValueError):
        setup_logging("LOUD", json=False, stream=io.StringIO())


# --------------------------------------------------------------- Airflow


def test_airflow_detection(monkeypatch):
    assert running_in_airflow() is False
    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", "coingecko_pipeline")
    assert running_in_airflow() is True


def test_airflow_mode_keeps_existing_handlers(monkeypatch):
    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", "coingecko_pipeline")
    root = logging.getLogger()
    airflow_buf = io.StringIO()
    airflow_handler = logging.StreamHandler(airflow_buf)
    airflow_fmt = logging.Formatter("AF %(message)s")
    airflow_handler.setFormatter(airflow_fmt)
    root.addHandler(airflow_handler)
    root_level = root.level

    setup_logging("INFO", json=True)
    setup_logging("INFO", json=True)  # still idempotent

    assert ours(root) == []  # no handler of ours added
    assert airflow_handler in root.handlers  # theirs untouched
    assert airflow_handler.formatter is airflow_fmt
    assert root.level == root_level  # root level untouched
    assert sum(isinstance(f, RunIdFilter) for f in airflow_handler.filters) == 1

    with bind_run_id("manual__1"):
        logging.getLogger("src.loader").warning("hello")
    assert "AF hello" in airflow_buf.getvalue()
