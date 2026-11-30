"""Logging setup shared by the CLI, the Airflow tasks and the Kafka workers.

Design
------
* **stdlib only.** Every module keeps using ``logging.getLogger(__name__)``;
  this file only decides *where* and *how* records are written.
* **Correlation id.** :func:`bind_run_id` stores a ``run_id`` in a
  :class:`~contextvars.ContextVar`; :class:`RunIdFilter` copies it onto every
  record, so all lines of one pipeline run (or one Kafka batch) can be grepped
  or filtered together. ContextVars are per-thread and per-asyncio-task, so
  concurrent runs never see each other's id.
* **Two output formats.** A readable console line for humans
  (``2026-12-10 12:00:00,123 INFO     [run-42] src.loader: loaded 300 rows``)
  or one JSON object per line for log shippers (``CG_LOG_JSON=true``)::

      {
          "ts": "2026-12-10T12:00:00.123+00:00",
          "level": "INFO",
          "logger": "src.loader",
          "msg": "loaded 300 rows",
          "run_id": "run-42",
          "rows": 300,
      }

  Anything passed via ``extra={...}`` becomes a top-level JSON key.
* **Idempotent.** Our handler is tagged; calling :func:`setup_logging` again
  replaces it instead of stacking a second one (no duplicated lines).

Airflow
-------
Inside an Airflow task the root logger already has Airflow's handlers, which
ship the task log to the UI / remote storage. Replacing them would make the
task logs vanish from the UI. So when we detect Airflow (the task runner
exports ``AIRFLOW_CTX_DAG_ID``), :func:`setup_logging` **does not add or remove
handlers and does not change formatters**: it only attaches
:class:`RunIdFilter` to the existing handlers (so ``record.run_id`` is
available, falling back to Airflow's ``AIRFLOW_CTX_DAG_RUN_ID``), sets the
level of our ``src`` package logger, and quiets noisy third-party loggers.
"""

from __future__ import annotations

import json as jsonlib
import logging
import os
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime
from typing import IO, Any, Final

__all__ = [
    "JsonFormatter",
    "RunIdFilter",
    "bind_run_id",
    "get_run_id",
    "running_in_airflow",
    "setup_logging",
]

CONSOLE_FORMAT: Final = "%(asctime)s %(levelname)-8s [%(run_id)s] %(name)s: %(message)s"
NO_RUN_ID: Final = "-"
APP_LOGGER: Final = "src"
NOISY_LOGGERS: Final = (
    "selenium",
    "urllib3",
    "kafka",
    "confluent_kafka",
    "WDM",  # webdriver-manager
)

_HANDLER_MARK: Final = "_cg_managed"

_run_id: ContextVar[str | None] = ContextVar("cg_run_id", default=None)

# Attributes every LogRecord has; anything else on a record came from ``extra``.
_RESERVED_ATTRS: Final = frozenset(
    vars(logging.LogRecord("x", logging.INFO, "x", 0, "x", None, None))
) | {"message", "asctime", "run_id", "taskName"}


# ---------------------------------------------------------------- run id


def get_run_id() -> str | None:
    """The run id bound in the current context, or ``None``."""
    return _run_id.get()


@contextmanager
def bind_run_id(run_id: str) -> Iterator[str]:
    """Attach ``run_id`` to every log record emitted inside the block.

    Nested binds restore the outer id on exit (token-based reset)::

        with bind_run_id(context["run_id"]):
            pipeline.run()
    """
    token = _run_id.set(str(run_id))
    try:
        yield str(run_id)
    finally:
        _run_id.reset(token)


def _current_run_id() -> str:
    return _run_id.get() or os.environ.get("AIRFLOW_CTX_DAG_RUN_ID") or NO_RUN_ID


class RunIdFilter(logging.Filter):
    """Injects ``record.run_id``; never drops a record.

    Attached to *handlers* (not loggers) because logger-level filters are not
    applied to records propagated from child loggers.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        if not getattr(record, "run_id", None):
            record.run_id = _current_run_id()
        return True


# ------------------------------------------------------------- formatters


class JsonFormatter(logging.Formatter):
    """One JSON object per line: ts, level, logger, msg, run_id, extras, exc."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, tz=UTC).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
            "run_id": getattr(record, "run_id", None) or _current_run_id(),
        }
        for key, value in record.__dict__.items():
            if key not in _RESERVED_ATTRS and not key.startswith("_"):
                payload[key] = value
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        if record.stack_info:
            payload["stack"] = self.formatStack(record.stack_info)
        # default=str: Paths, datetimes, Decimals in ``extra`` never crash logging
        return jsonlib.dumps(payload, default=str, ensure_ascii=False)


# ------------------------------------------------------------------ setup


def running_in_airflow() -> bool:
    """True inside an Airflow task process (the runner exports AIRFLOW_CTX_*)."""
    return "AIRFLOW_CTX_DAG_ID" in os.environ


def _resolve_level(level: int | str | None) -> int:
    if level is None:
        from src.config import get_settings  # lazy: keep import side-effect free

        return get_settings().log_level_int
    if isinstance(level, int):
        return level
    mapping = logging.getLevelNamesMapping()
    try:
        return mapping[level.strip().upper()]
    except KeyError:
        raise ValueError(f"unknown log level: {level!r}") from None


def _resolve_json(json: bool | None) -> bool:
    if json is None:
        from src.config import get_settings

        return get_settings().log_json
    return json


def _quiet_noisy_loggers() -> None:
    for name in NOISY_LOGGERS:
        logging.getLogger(name).setLevel(logging.WARNING)


def _ensure_filter(handler: logging.Handler) -> None:
    if not any(isinstance(f, RunIdFilter) for f in handler.filters):
        handler.addFilter(RunIdFilter())


def setup_logging(
    level: int | str | None = None,
    json: bool | None = None,
    *,
    stream: IO[str] | None = None,
    airflow: bool | None = None,
) -> logging.Logger:
    """Configure logging for the process. Safe to call more than once.

    Args:
        level: ``"INFO"``, ``logging.DEBUG``, ... Defaults to ``CG_LOG_LEVEL``.
        json: JSON lines instead of the console format. Defaults to ``CG_LOG_JSON``.
        stream: Where our handler writes (default ``sys.stderr``).
        airflow: Force Airflow mode on/off; default auto-detects
            (see module docstring).

    Returns:
        The root logger.
    """
    resolved_level = _resolve_level(level)
    root = logging.getLogger()
    in_airflow = running_in_airflow() if airflow is None else airflow

    if in_airflow:
        # Leave Airflow's handlers/formatters alone; only enrich records.
        for handler in root.handlers:
            _ensure_filter(handler)
        logging.getLogger(APP_LOGGER).setLevel(resolved_level)
        _quiet_noisy_loggers()
        return root

    use_json = _resolve_json(json)

    # Idempotency: drop the handler a previous call installed, keep foreign ones
    # (e.g. pytest's caplog handler).
    for handler in list(root.handlers):
        if getattr(handler, _HANDLER_MARK, False):
            root.removeHandler(handler)
            handler.close()

    handler = logging.StreamHandler(stream if stream is not None else sys.stderr)
    setattr(handler, _HANDLER_MARK, True)
    handler.setFormatter(JsonFormatter() if use_json else logging.Formatter(CONSOLE_FORMAT))
    handler.addFilter(RunIdFilter())
    root.addHandler(handler)
    root.setLevel(resolved_level)

    _quiet_noisy_loggers()
    logging.captureWarnings(True)  # route warnings.warn() through logging
    return root
