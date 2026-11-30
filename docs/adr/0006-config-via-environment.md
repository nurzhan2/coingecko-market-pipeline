# ADR-0006: Configuration via environment variables (12-factor)

- **Status:** Accepted. Implementation is **partial** (core pipeline wired; scraper, cleaner, streaming and dashboard pending): see "Current state" below.
- **Date:** 2026-12-10
- **Implemented in:** `src/config.py`, `.env.example`, `src/logging_config.py`; module-local configs in `src/scraper.py` (`ScraperConfig`), `src/streaming/config.py` (`StreamingSettings`), `app/db.py` (`COINGECKO_DB`)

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

## Current state (2026-12-10)

- **Wired:**
  - `src/pipeline.py`: `raw_dir`, `pages` (`CG_PAGES`), `project_root`;
  - `src/loader.py`: paths such as `db_path`;
  - `src/quality.py`: `MIN_ROWS` from `CG_MIN_ROWS`;
  - `setup_logging()` and `bind_run_id()`, called by the CLI (`python -m src.pipeline`) and by the DAG tasks.
- **Not yet wired:**
  - `src/scraper.py` and `src/categories_scraper.py` read their own `os.getenv` variables, and `BASE_URL` and `UA` are constants;
  - `src/cleaner.py` computes its own `DATA_DIR`, so it ignores `CG_DATA_DIR` and `CG_CLEAN_DIR`;
  - `src/streaming/config.py` and `app/db.py` have their own variables.
- So there are still parallel config sources with **different variable names**:
  - `src/config.py`: `CG_PAGE_TIMEOUT_S`, `CG_SLEEP_BETWEEN_PAGES_S`, `CG_MAX_RETRIES` ("retries", `>= 0`), `CG_KAFKA__*` (`batch_size` default 100).
  - `src/scraper.py` `ScraperConfig.from_env()`: `CG_PAGES`, `CG_HEADLESS`, `CG_PAGE_LOAD_TIMEOUT`, `CG_WAIT_TIMEOUT`, `CG_MAX_RETRIES` ("attempts", min 1), `CG_BACKOFF`, `CG_PAGE_DELAY`.
  - `src/streaming/config.py` `StreamingSettings.from_env()`: `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_RAW_TOPIC`, `KAFKA_DLQ_TOPIC`, `KAFKA_GROUP_ID`, `KAFKA_BATCH_SIZE` (default 500), `KAFKA_BATCH_TIMEOUT_S`, `KAFKA_FLUSH_TIMEOUT_S`.
- `app/db.py` reads `COINGECKO_DB` (no `CG_` prefix).
- Target state: the scraper, cleaner, streaming and dashboard configs read from `get_settings()`, and the streaming CLIs call `setup_logging()` instead of `logging.basicConfig`.

## Consequences

- (+) One documented place for every setting. The same image or code runs in every environment, and misconfiguration fails fast with a clear pydantic error.
- (+) Tests isolate configuration without touching `os.environ`.
- (−) Until the wiring is finished, the `.env.example` names do not all reach the code that uses them (for example `CG_PAGE_TIMEOUT_S` does not affect the scraper). This is a known gap.
- (−) The settings are cached per process: changing the environment at runtime needs `clear_settings_cache()`.

## Alternatives considered

| Option | Why not |
|---|---|
| Constants in code | requires edits per environment; no validation |
| YAML/TOML config file | another file to ship and mount; environment variables are the native interface of Docker, Airflow and CI |
| Airflow Variables/Connections | ties business code to Airflow; the CLI and the Kafka workers run without Airflow |
| Plain `os.getenv` everywhere | no types, no validation, names scattered across modules (the current partial state shows exactly this cost) |
