# Developer setup

## Prerequisites

- Python 3.12+ (`requires-python = ">=3.12"`; the author's venv uses 3.14, CI and the Docker image use 3.12)
- GNU make and bash for the `make` targets (`sudo apt install make` on Ubuntu/WSL). On Windows without make, use the plain `pip` commands below.
- Google Chrome. You only need it for the live scrape (`make run`).
- Docker. You only need it for Kafka (`make kafka-up`) and the container image.
- Airflow does not run natively on Windows. Use WSL, Linux, macOS or Docker for the DAG. Everything else runs on Windows too.

## Requirements files

| file | contents |
|---|---|
| `requirements.txt` | everything except Airflow: selenium, pandas, numpy, pydantic, pydantic-settings, matplotlib, streamlit, plotly, pytest |
| `requirements-airflow.txt` | `apache-airflow==3.3.2` only. Must be installed with the official Airflow constraints file for your Python version |
| `requirements-dev.txt` | `-r requirements.txt` plus pytest-cov, coverage, ruff, mypy, pandas-stubs, pre-commit |
| `requirements-streaming.txt` | optional Kafka client `confluent-kafka==2.16.2` (the tests do not need it) |

## First-time setup

With Airflow (Linux, macOS or WSL):

```bash
make install         # creates ./venv, installs Airflow with constraints, then requirements-dev.txt
pre-commit install   # optional: run ruff and the file-hygiene hooks on every commit
```

`make install` first checks that the constraints file
`https://raw.githubusercontent.com/apache/airflow/constraints-<AIRFLOW_VERSION>/constraints-<PY>.txt`
exists for the venv's Python version and stops with a clear message if it does not. It then
installs `apache-airflow==<AIRFLOW_VERSION>` with that constraints file, and after that
`requirements-dev.txt` (which includes `requirements.txt`). Do not pass `--constraint` together
with `-r requirements.txt` in one command: the constraints file can pin pandas, numpy or
selenium to other versions, and pip then fails to resolve.

Without Airflow (any OS):

```bash
make install-core    # creates ./venv, installs requirements-dev.txt
```

or by hand, for example on Windows:

```bash
python -m venv venv
venv\Scripts\pip install -r requirements.txt     # Linux/macOS: venv/bin/pip
venv\Scripts\python -m pytest -q                 # tests/test_dag.py is skipped without Airflow
```

The equivalent manual Airflow install is described at the top of `requirements-airflow.txt`.
For the Kafka layer add `pip install -r requirements-streaming.txt`.

## Make targets

Run `make` or `make help` to list them all.

| target | what it does |
|---|---|
| `help` | List the targets (this is the default). |
| `venv` | Create `./venv` if it does not exist, then upgrade pip. |
| `install` | Check the constraints file, install Airflow with it, then `requirements-dev.txt`. Linux/macOS/WSL. |
| `install-core` | Install `requirements-dev.txt` only (everything except Airflow). |
| `lint` | Run `ruff check .` and `ruff format --check .`. |
| `format` | Run `ruff check --fix .` and `ruff format .`. This rewrites files. |
| `typecheck` | Run `mypy src`. |
| `test` | Run `pytest -q` (153 tests). The config is in `pytest.ini`. |
| `cov` | Run pytest with coverage and write a terminal report and `htmlcov/`. The config is in `pyproject.toml`. |
| `run` | Run the full pipeline: scrape, clean, validate, load into SQLite, report. Needs Chrome and network. |
| `run-offline` | Run the same pipeline without scraping. It reuses the newest `data/raw/*.csv`. |
| `analytics` | Run `python -m src.analytics` to build the charts and summary. |
| `dashboard` | Run `streamlit run app/dashboard.py`. |
| `airflow` | Run `airflow standalone` with `AIRFLOW__CORE__DAGS_FOLDER=./dags` and no example DAGs. |
| `kafka-up` / `kafka-down` | Run `docker compose up -d` / `down` for the Kafka broker. Override the file with `COMPOSE_FILE=`. |
| `produce` / `consume` | Run `python -m src.streaming.producer` (newest `data/raw/2*.csv`) / `consumer`. Need `requirements-streaming.txt`. |
| `clean` | Delete caches, coverage output and build artefacts. Keeps `data/` and `venv/`. |

You can override variables on the command line, for example
`make test PYTHON=python3`, `make install AIRFLOW_VERSION=3.3.2` or
`make install SYSTEM_PYTHON=python3.12`.

## Tooling configuration

- **ruff** (`pyproject.toml`): line length 100, target py312. Enabled rule sets: E, W, F, I, B,
  UP, SIM, C4, and pylint PLE/PLW/PLC plus a few PLR rules. Tests, DAGs and the Streamlit app
  have their own per-file ignores.
- **mypy** (`pyproject.toml`): `python_version = 3.12`, `check_untyped_defs`,
  `ignore_missing_imports` and `warn_unused_ignores`. It is not in strict mode.
- **coverage** (`pyproject.toml`): measures `src` and `dags` with branch coverage. `src/scraper.py`
  is excluded because it needs a real browser.
- **pytest** (`pytest.ini`): this file wins over any pytest section in `pyproject.toml`.
- **pre-commit** (`.pre-commit-config.yaml`): ruff-check, ruff-format, end-of-file-fixer,
  trailing-whitespace, check-yaml, check-toml, check-added-large-files and mixed-line-ending.
- **.editorconfig**: UTF-8, LF line endings, 4 spaces (tabs in the Makefile).

## Docker

```bash
docker build -t coingecko-pipeline .
docker run --rm -v "$PWD/data:/app/data" coingecko-pipeline                         # offline run
docker run --rm -v "$PWD/data:/app/data" coingecko-pipeline python -m src.pipeline   # live scrape
```

The build has two stages. The builder stage creates a venv with Airflow (installed with
constraints) and then `requirements.txt`. The runtime stage is `python:3.12-slim` with Google
Chrome stable and runs as the non-root user `app`. It contains `src/`, `sql/`, `dags/` and a
seed `data/raw/` snapshot. The default command runs the offline pipeline.

## Continuous integration

`.github/workflows/ci.yml` runs on every push, on every pull request, and on manual dispatch.

1. **lint** (Ubuntu): runs `ruff check` with the version pinned in `requirements-dev.txt`, then
   `ruff format --check`. The format check is `continue-on-error`.
2. **test** (Ubuntu, Python 3.12, with pip cache):
   - installs `requirements-airflow.txt` with the official constraints URL, then
     `requirements-dev.txt`, then runs `pip check`
   - runs `mypy src`
   - checks that Airflow lists `coingecko_market_pipeline` with no import errors
   - runs `pytest --cov` and uploads `coverage.xml` and `pytest-report.xml` as artifacts
3. **core** (Windows, Python 3.12, no Airflow): installs `requirements.txt`, runs `pip check`,
   `python -m pytest -q` (the DAG tests are skipped), and an offline pipeline run on
   `data/raw/2026-12-10.csv` into a temporary database.

The tests need no network, Chrome or Kafka. Selenium and the Kafka client are replaced with
fakes.
