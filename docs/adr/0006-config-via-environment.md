# ADR-0006: Configuration via environment variables (12-factor)

- **Status:** Accepted. Fully wired since 2026-12-11 (v1.1.0): see "Current state" below.
- **Date:** 2026-12-10
- **Implemented in:** `src/config.py`, `.env.example`, `src/logging_config.py`; read by `src/scraper.py` (`ScraperConfig.from_env`), `src/cleaner.py`, `src/quality.py`, `src/loader.py`, `src/pipeline.py`, `src/streaming/config.py` (`StreamingSettings.from_env`) and `app/db.py`

## Context

In the 2026-11-26 version, paths, page counts, timeouts and thresholds were constants inside each module (`Path(__file__).parent.parent / "data"`, `pages=3`, `MIN_ROWS=200`). The same code now runs on a laptop, in an Airflow task, in Docker (Kafka at `kafka:29092` instead of `localhost:9092`) and in tests with temporary directories. Editing code per environment is error-prone, and a bad value (for example `pages=0`) should fail at start-up, not produce an empty scrape at night.

## Decision

- **`src/config.py`:** one pydantic-settings `Settings` model, read once and cached with `get_settings()` (`lru_cache`).
  - Prefix `CG_` (for example `CG_PAGES=5`, `CG_LOG_JSON=true`). Nested Kafka settings use `CG_KAFKA__BOOTSTRAP_SERVERS`.
  - Precedence: explicit kwargs > environment > `.env` (git-ignored; `.env.example` documents every variable) > defaults.
  - Validated at start-up: `pages >= 1`; `base_url` must be http(s) and contain `{}`; the log level must be valid; Kafka `dlq_topic` must differ from `raw_topic`.
  - Relative paths resolve against `project_root`. `raw_dir`, `clean_dir`, `debug_dir` and `db_path` follow `CG_DATA_DIR` unless set explicitly, so the working directory does not matter.
  - Test helpers: `override_settings(**kw)` (a ContextVar) and `clear_settings_cache()`.
- **`src/logging_config.py`:** `setup_logging()` with stdlib logging only, a human-readable or JSON format (`CG_LOG_JSON`), and a `run_id` correlation id (`bind_run_id`, `RunIdFilter`). It is idempotent (no duplicate handlers). Under Airflow (`AIRFLOW_CTX_DAG_ID` set) it does **not** replace Airflow's handlers, so task logs stay visible in the UI.
- No secrets are needed today. If they are, they come from the environment or a secret backend, never from the repository.

## Current state (v1.1.0, 2026-12-11)

`get_settings()` is the single source of defaults for every module:

| Module | Settings it reads |
|---|---|
| `src/scraper.py` (`ScraperConfig.from_env`, also used by `src/categories_scraper.py`) | `base_url`, `user_agent`, `data_dir`, `debug_dir`, `pages`, `headless`, `page_timeout_s`, `sleep_between_pages_s`, `max_retries` |
| `src/cleaner.py` | `data_dir` |
| `src/quality.py` | `min_rows` (`MIN_ROWS`) |
| `src/loader.py` | `project_root`, `db_path`, `schema_path`, `views_path` |
| `src/pipeline.py` | `project_root`, `raw_dir`, `clean_dir`, `pages` |
| `app/db.py` | `db_path` |
| `src/streaming/config.py` (`StreamingSettings.from_env`) | `kafka.*` (`CG_KAFKA__*`) |

`CG_MAX_RETRIES` counts retries; the scraper counts attempts, so it uses `max_retries + 1` (default 4 attempts per page).

**Remaining module-specific overrides** (read on top of the central defaults, kept for backwards compatibility or because they have no central equivalent):

- `src/scraper.py`: `CG_PAGE_LOAD_TIMEOUT` and `CG_WAIT_TIMEOUT` (both default to `CG_PAGE_TIMEOUT_S`), `CG_BACKOFF` (first retry delay, default 5 s).
- `src/streaming/config.py`: `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_RAW_TOPIC`, `KAFKA_DLQ_TOPIC`, `KAFKA_GROUP_ID`, `KAFKA_BATCH_SIZE`, `KAFKA_BATCH_TIMEOUT_S` override the matching `CG_KAFKA__*` values; `KAFKA_CLIENT_ID` and `KAFKA_FLUSH_TIMEOUT_S` exist only here.
- `app/db.py`: `COINGECKO_DB` overrides `CG_DB_PATH` for the dashboard only.

`setup_logging()` and `bind_run_id()` are called by the CLI (`python -m src.pipeline`) and the DAG tasks. The other `python -m` entry points (streaming CLIs, `src.loader`, `src.quality`, ...) still use `logging.basicConfig`.

## Consequences

- (+) One documented place for every setting. The same image or code runs in every environment, and misconfiguration fails fast with a clear pydantic error.
- (+) Tests isolate configuration without touching `os.environ`.
- (−) A few legacy override names remain (listed above), so two names can set the same value. The module-specific name wins.
- (−) The settings are cached per process: changing the environment at runtime needs `clear_settings_cache()`.

## Alternatives considered

| Option | Why not |
|---|---|
| Constants in code | requires edits per environment; no validation |
| YAML/TOML config file | another file to ship and mount; environment variables are the native interface of Docker, Airflow and CI |
| Airflow Variables/Connections | ties business code to Airflow; the CLI and the Kafka workers run without Airflow |
| Plain `os.getenv` everywhere | no types, no validation, names scattered across modules (the partially wired 1.0.0 state showed exactly this cost) |
