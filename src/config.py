"""Central, typed configuration for the CoinGecko pipeline.

Why this module exists
----------------------
Following the 12-factor app principle "store config in the environment", every
value that can differ between a laptop, the Airflow worker, a Docker container
and the test suite lives here and nowhere else:

* **One source of truth.** Modules ask ``get_settings()`` instead of each one
  computing its own ``Path(__file__).parent.parent / "data"``.
* **Environment overrides, no code edits.** Every field can be set with a
  ``CG_``-prefixed environment variable (``CG_PAGES=5``, ``CG_LOG_JSON=true``).
  Nested Kafka fields use a double underscore:
  ``CG_KAFKA__BOOTSTRAP_SERVERS=broker:29092``.
* **Optional ``.env`` file** in the project root for local development
  (git-ignored; ``.env.example`` documents every variable). Precedence, highest
  first: explicit kwargs > real environment > ``.env`` > defaults below.
* **Fail fast.** pydantic validates types and ranges at start-up, so
  ``CG_PAGES=0`` or ``CG_LOG_LEVEL=LOUD`` crash immediately with a clear message
  instead of producing an empty scrape at 3 a.m.

Path rules
----------
``project_root`` defaults to the repository root (the parent of ``src/``).
Any *relative* path given for another path field is resolved against
``project_root``, so the pipeline behaves the same no matter which working
directory Airflow or a shell starts it from. Absolute paths are used as-is.

``raw_dir``, ``clean_dir``, ``debug_dir`` and ``db_path`` default to locations
*inside* ``data_dir``: moving ``CG_DATA_DIR`` moves all of them, unless one is
set explicitly.

Usage::

    from src.config import get_settings

    settings = get_settings()
    settings.raw_dir / "2026-11-26.csv"
    settings.kafka.raw_topic

In tests, either ``monkeypatch.setenv(...)`` followed by
``clear_settings_cache()``, or ``with override_settings(pages=1): ...``.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from functools import lru_cache
from pathlib import Path
from typing import Any, Self

from pydantic import BaseModel, Field, ValidationInfo, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

__all__ = [
    "PROJECT_ROOT",
    "KafkaSettings",
    "Settings",
    "clear_settings_cache",
    "get_settings",
    "override_settings",
]

#: Repository root: ``src/config.py`` -> ``src`` -> root.
PROJECT_ROOT: Path = Path(__file__).resolve().parent.parent

_DEFAULT_UA = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/156.0.0.0 Safari/537.36"
)

_VALID_LOG_LEVELS = frozenset({"CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG", "NOTSET"})

# Path fields that default to a location inside ``data_dir`` (field -> default
# relative to data_dir). Used by the resolver below.
_DATA_CHILDREN: dict[str, Path] = {
    "raw_dir": Path("raw"),
    "clean_dir": Path("clean"),
    "debug_dir": Path("debug"),
    "db_path": Path("output.db"),
}
# Path fields resolved directly against ``project_root``.
_ROOT_RELATIVE: tuple[str, ...] = ("data_dir", "schema_path", "views_path")


class KafkaSettings(BaseModel):
    """Kafka streaming settings (env: ``CG_KAFKA__<FIELD>``).

    A nested model keeps the streaming knobs grouped: ``settings.kafka.raw_topic``
    reads better than ``settings.kafka_raw_topic`` and the whole block can be
    handed to the producer/consumer as one object.
    """

    bootstrap_servers: str = Field(
        default="localhost:9092",
        description="Comma-separated host:port list of Kafka brokers.",
    )
    raw_topic: str = Field(default="coingecko.market.raw", min_length=1)
    dlq_topic: str = Field(
        default="coingecko.market.dlq",
        min_length=1,
        description="Dead-letter queue for messages that fail validation.",
    )
    group_id: str = Field(default="sqlite-loader", min_length=1)
    batch_size: int = Field(default=100, ge=1, description="Max messages per SQLite write.")
    batch_timeout_s: float = Field(
        default=5.0, gt=0, description="Flush a partial batch after this many seconds."
    )

    @field_validator("dlq_topic")
    @classmethod
    def _dlq_differs_from_raw(cls, v: str, info: ValidationInfo) -> str:
        if v == info.data.get("raw_topic"):
            raise ValueError("dlq_topic must differ from raw_topic (DLQ would loop)")
        return v


class Settings(BaseSettings):
    """All runtime configuration. Construct via :func:`get_settings`."""

    model_config = SettingsConfigDict(
        env_prefix="CG_",
        env_file=PROJECT_ROOT / ".env",  # absolute: independent of the CWD
        env_file_encoding="utf-8",
        env_nested_delimiter="__",
        extra="ignore",  # unknown CG_* vars are not an error (forward compat)
    )

    # ------------------------------------------------------------- paths
    project_root: Path = PROJECT_ROOT
    data_dir: Path = Path("data")
    raw_dir: Path = Path("data/raw")
    clean_dir: Path = Path("data/clean")
    debug_dir: Path = Path("data/debug")
    db_path: Path = Path("data/output.db")
    schema_path: Path = Path("sql/schema.sql")
    views_path: Path = Path("sql/views.sql")

    # ----------------------------------------------------------- scraper
    base_url: str = Field(
        default="https://www.coingecko.com/?page={}",
        description="Listing URL template; '{}' is replaced by the page number.",
    )
    pages: int = Field(default=3, description="Listing pages to scrape (100 coins each).")
    page_timeout_s: float = Field(default=30.0, gt=0, description="Page-load and wait timeout.")
    headless: bool = True
    user_agent: str = _DEFAULT_UA
    sleep_between_pages_s: float = Field(default=2.0, ge=0, description="Politeness delay.")
    max_retries: int = Field(default=3, ge=0, description="Retries per page before giving up.")

    # ----------------------------------------------------------- quality
    min_rows: int = Field(default=200, ge=1, description="Hard rule: minimum clean rows.")

    # ------------------------------------------------------------- kafka
    kafka: KafkaSettings = Field(default_factory=KafkaSettings)

    # ----------------------------------------------------------- logging
    log_level: str = "INFO"
    log_json: bool = Field(
        default=False, description="One JSON object per line (for log shippers)."
    )

    # -------------------------------------------------------- validators
    @field_validator("pages")
    @classmethod
    def _pages_positive(cls, v: int) -> int:
        if v < 1:
            raise ValueError("pages must be >= 1")
        return v

    @field_validator("base_url")
    @classmethod
    def _base_url_has_placeholder(cls, v: str) -> str:
        if "{}" not in v:
            raise ValueError("base_url must contain a '{}' placeholder for the page number")
        if not v.startswith(("http://", "https://")):
            raise ValueError("base_url must be an http(s) URL")
        return v

    @field_validator("log_level", mode="before")
    @classmethod
    def _normalise_log_level(cls, v: object) -> str:
        level = str(v).strip().upper()
        if level not in _VALID_LOG_LEVELS:
            raise ValueError(f"log_level must be one of {sorted(_VALID_LOG_LEVELS)}")
        return level

    @field_validator("project_root")
    @classmethod
    def _resolve_root(cls, v: Path) -> Path:
        return v.expanduser().resolve()

    @model_validator(mode="after")
    def _resolve_paths(self) -> Self:
        """Make every path absolute (see module docstring for the rules)."""
        root = self.project_root
        explicit = self.model_fields_set

        def absolute(p: Path) -> Path:
            p = p.expanduser()
            return (p if p.is_absolute() else root / p).resolve()

        for name in _ROOT_RELATIVE:
            setattr(self, name, absolute(getattr(self, name)))
        for name, child in _DATA_CHILDREN.items():
            if name in explicit:
                setattr(self, name, absolute(getattr(self, name)))
            else:  # follow data_dir so CG_DATA_DIR relocates everything
                setattr(self, name, (self.data_dir / child).resolve())
        return self

    # ------------------------------------------------------------ helpers
    @property
    def log_level_int(self) -> int:
        """``log_level`` as the numeric constant ``logging`` expects."""
        return logging.getLevelNamesMapping()[self.log_level]

    def page_url(self, page: int) -> str:
        """Listing URL for one page (1-based)."""
        return self.base_url.format(page)


# ------------------------------------------------------------------ access

_override: ContextVar[Settings | None] = ContextVar("cg_settings_override", default=None)


@lru_cache(maxsize=1)
def _cached_settings() -> Settings:
    return Settings()


def get_settings() -> Settings:
    """Return the process-wide settings, parsed once and cached.

    Caching means the environment is read a single time (cheap repeated calls,
    consistent values for the whole run). Inside :func:`override_settings` the
    override is returned instead.
    """
    override = _override.get()
    return override if override is not None else _cached_settings()


def clear_settings_cache() -> None:
    """Forget the cached settings so the next call re-reads the environment."""
    _cached_settings.cache_clear()


@contextmanager
def override_settings(**overrides: Any) -> Iterator[Settings]:
    """Temporarily make :func:`get_settings` return ``Settings(**overrides)``.

    Kwargs take precedence over environment variables. Intended for tests::

        with override_settings(pages=1, data_dir=tmp_path) as s:
            run_pipeline()  # code calling get_settings() sees s
    """
    settings = Settings(**overrides)
    token = _override.set(settings)
    try:
        yield settings
    finally:
        _override.reset(token)
