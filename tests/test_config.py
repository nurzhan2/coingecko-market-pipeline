"""Tests for src/config.py: env overrides, validation, path resolution, caching."""

import os
from pathlib import Path

import pytest
from pydantic import ValidationError

from src.config import (
    PROJECT_ROOT,
    KafkaSettings,
    Settings,
    clear_settings_cache,
    get_settings,
    override_settings,
)


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    """Isolate every test from the developer's shell and the settings cache."""
    for key in list(os.environ):
        if key.upper().startswith("CG_"):
            monkeypatch.delenv(key, raising=False)
    clear_settings_cache()
    yield
    clear_settings_cache()


def make(**kwargs) -> Settings:
    """Settings that ignore any local .env file."""
    return Settings(_env_file=None, **kwargs)


# ------------------------------------------------------------- defaults


def test_defaults_match_previous_hardcoded_values():
    s = make()
    assert s.project_root == PROJECT_ROOT
    assert s.data_dir == PROJECT_ROOT / "data"
    assert s.raw_dir == PROJECT_ROOT / "data" / "raw"
    assert s.clean_dir == PROJECT_ROOT / "data" / "clean"
    assert s.db_path == PROJECT_ROOT / "data" / "output.db"
    assert s.schema_path == PROJECT_ROOT / "sql" / "schema.sql"
    assert s.views_path == PROJECT_ROOT / "sql" / "views.sql"
    assert s.pages == 3
    assert s.headless is True
    assert s.min_rows == 200
    assert s.page_url(2) == "https://www.coingecko.com/?page=2"
    assert s.kafka.raw_topic == "coingecko.market.raw"
    assert s.kafka.dlq_topic == "coingecko.market.dlq"
    assert s.kafka.group_id == "sqlite-loader"
    assert s.log_level == "INFO" and s.log_json is False


def test_schema_path_points_at_real_file():
    assert make().schema_path.is_file()


# --------------------------------------------------------- env overrides


def test_env_overrides_scalar_fields(monkeypatch):
    monkeypatch.setenv("CG_PAGES", "5")
    monkeypatch.setenv("CG_HEADLESS", "false")
    monkeypatch.setenv("CG_MIN_ROWS", "450")
    monkeypatch.setenv("CG_LOG_LEVEL", "debug")
    monkeypatch.setenv("CG_LOG_JSON", "1")
    s = make()
    assert s.pages == 5
    assert s.headless is False
    assert s.min_rows == 450
    assert s.log_level == "DEBUG"
    assert s.log_json is True


def test_env_overrides_nested_kafka_partially(monkeypatch):
    monkeypatch.setenv("CG_KAFKA__BOOTSTRAP_SERVERS", "broker:29092")
    monkeypatch.setenv("CG_KAFKA__BATCH_SIZE", "50")
    s = make()
    assert s.kafka.bootstrap_servers == "broker:29092"
    assert s.kafka.batch_size == 50
    assert s.kafka.raw_topic == "coingecko.market.raw"  # untouched default kept


def test_env_file_is_read(tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text("CG_PAGES=7\nCG_KAFKA__GROUP_ID=from-dotenv\n")
    s = Settings(_env_file=env_file)
    assert s.pages == 7
    assert s.kafka.group_id == "from-dotenv"


def test_real_env_beats_env_file(tmp_path, monkeypatch):
    env_file = tmp_path / ".env"
    env_file.write_text("CG_PAGES=7\n")
    monkeypatch.setenv("CG_PAGES", "2")
    assert Settings(_env_file=env_file).pages == 2


# ------------------------------------------------------------ validators


@pytest.mark.parametrize("pages", [0, -1])
def test_pages_must_be_positive(pages):
    with pytest.raises(ValidationError, match="pages"):
        make(pages=pages)


def test_pages_zero_from_env_is_rejected(monkeypatch):
    monkeypatch.setenv("CG_PAGES", "0")
    with pytest.raises(ValidationError, match="pages must be >= 1"):
        get_settings()


@pytest.mark.parametrize(
    "kwargs",
    [
        {"min_rows": 0},
        {"page_timeout_s": 0},
        {"max_retries": -1},
        {"log_level": "LOUD"},
        {"base_url": "https://www.coingecko.com/"},  # no {} placeholder
        {"base_url": "ftp://example.com/{}"},
    ],
)
def test_invalid_values_rejected(kwargs):
    with pytest.raises(ValidationError):
        make(**kwargs)


def test_kafka_validators():
    with pytest.raises(ValidationError):
        KafkaSettings(batch_size=0)
    with pytest.raises(ValidationError, match="dlq_topic"):
        KafkaSettings(raw_topic="t", dlq_topic="t")


# --------------------------------------------------------- path handling


def test_relative_paths_resolve_under_project_root():
    s = make(db_path="tmp/test.db", schema_path="sql/schema.sql")
    assert s.db_path == PROJECT_ROOT / "tmp" / "test.db"
    for p in (
        s.data_dir,
        s.raw_dir,
        s.clean_dir,
        s.debug_dir,
        s.db_path,
        s.schema_path,
        s.views_path,
    ):
        assert p.is_absolute()
        assert p.is_relative_to(PROJECT_ROOT)


def test_paths_independent_of_cwd(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    assert make().raw_dir == PROJECT_ROOT / "data" / "raw"


def test_absolute_paths_kept(tmp_path):
    s = make(db_path=tmp_path / "x.db")
    assert s.db_path == tmp_path / "x.db"


def test_data_children_follow_data_dir(tmp_path, monkeypatch):
    monkeypatch.setenv("CG_DATA_DIR", str(tmp_path / "d"))
    s = make()
    assert s.raw_dir == tmp_path / "d" / "raw"
    assert s.clean_dir == tmp_path / "d" / "clean"
    assert s.debug_dir == tmp_path / "d" / "debug"
    assert s.db_path == tmp_path / "d" / "output.db"


def test_explicit_child_beats_data_dir(tmp_path):
    s = make(data_dir=tmp_path / "d", raw_dir="elsewhere/raw")
    assert s.raw_dir == PROJECT_ROOT / "elsewhere" / "raw"
    assert s.clean_dir == tmp_path / "d" / "clean"


def test_project_root_override_moves_relative_paths(tmp_path):
    s = make(project_root=tmp_path)
    assert s.project_root == tmp_path.resolve()
    assert s.db_path == tmp_path.resolve() / "data" / "output.db"
    assert s.schema_path == tmp_path.resolve() / "sql" / "schema.sql"


# ------------------------------------------------------ caching/override


def test_get_settings_is_cached():
    assert get_settings() is get_settings()


def test_clear_cache_rereads_env(monkeypatch):
    assert get_settings().pages == 3
    monkeypatch.setenv("CG_PAGES", "9")
    assert get_settings().pages == 3  # still cached
    clear_settings_cache()
    assert get_settings().pages == 9


def test_override_settings_context_manager(tmp_path):
    base = get_settings()
    with override_settings(pages=1, data_dir=tmp_path) as s:
        assert get_settings() is s
        assert s.pages == 1
        assert s.raw_dir == tmp_path / "raw"
    assert get_settings() is base


def test_override_is_restored_on_error():
    base = get_settings()
    with pytest.raises(RuntimeError), override_settings(pages=2):
        raise RuntimeError
    assert get_settings() is base


def test_paths_are_path_objects():
    s = make()
    assert all(isinstance(p, Path) for p in (s.data_dir, s.db_path, s.schema_path))
