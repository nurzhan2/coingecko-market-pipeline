# CoinGecko market pipeline - developer shortcuts.
# Run `make` (or `make help`) to list every target.

SHELL := /bin/bash
.DEFAULT_GOAL := help

VENV            ?= venv
PYTHON          ?= $(VENV)/bin/python
PIP             ?= $(PYTHON) -m pip
SYSTEM_PYTHON   ?= python3
AIRFLOW_VERSION ?= 3.3.2
# Python minor version used to pick the matching Airflow constraints file.
# Recursive (=) on purpose: evaluated when a recipe runs, i.e. AFTER `venv`
# has created $(PYTHON), so the version always matches the venv interpreter.
PY_FOR_VERSION   = $(if $(wildcard $(PYTHON)),$(PYTHON),$(SYSTEM_PYTHON))
PY_MINOR         = $(shell $(PY_FOR_VERSION) -c 'import sys; print(f"{sys.version_info[0]}.{sys.version_info[1]}")' 2>/dev/null)
AIRFLOW_CONSTRAINTS ?= https://raw.githubusercontent.com/apache/airflow/constraints-$(AIRFLOW_VERSION)/constraints-$(PY_MINOR).txt
COMPOSE         ?= docker compose
COMPOSE_FILE    ?= docker-compose.yml

export PYTHONPATH := $(CURDIR)

.PHONY: help venv install install-core check-constraints lint format typecheck test cov run run-offline analytics \
        dashboard airflow kafka-up kafka-down produce consume clean

help: ## Show this help
	@echo "Usage: make <target>"
	@echo
	@grep -hE '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | \
	    awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

venv: ## Create the virtualenv in ./venv (if missing)
	@test -x $(PYTHON) || $(SYSTEM_PYTHON) -m venv $(VENV)
	@$(PIP) install --quiet --upgrade pip

install: check-constraints ## Full install: Airflow (constraints for this Python) + core + dev tools (Linux/macOS/WSL)
	$(PIP) install "apache-airflow==$(AIRFLOW_VERSION)" --constraint "$(AIRFLOW_CONSTRAINTS)"
	$(PIP) install -r requirements-dev.txt

install-core: venv ## Everything except Airflow: pipeline, tests, dashboard, dev tools (any OS)
	$(PIP) install -r requirements-dev.txt

check-constraints: venv
	@test -n "$(PY_MINOR)" || { echo "ERROR: could not run $(PY_FOR_VERSION) to detect the Python version." >&2; exit 1; }
	@echo "Python $(PY_MINOR): using Airflow constraints $(AIRFLOW_CONSTRAINTS)"
	@curl -fsSL -o /dev/null "$(AIRFLOW_CONSTRAINTS)" || { \
	    echo "" >&2; \
	    echo "ERROR: Airflow $(AIRFLOW_VERSION) has no constraints file for Python $(PY_MINOR)" >&2; \
	    echo "       (or it could not be downloaded): $(AIRFLOW_CONSTRAINTS)" >&2; \
	    echo "       Use a Python version Airflow $(AIRFLOW_VERSION) supports, e.g." >&2; \
	    echo "         rm -rf $(VENV) && make install SYSTEM_PYTHON=python3.12" >&2; \
	    echo "       or install everything except Airflow with: make install-core" >&2; \
	    exit 1; }

lint: ## Lint with ruff (check + format --check)
	$(PYTHON) -m ruff check .
	$(PYTHON) -m ruff format --check .

format: ## Auto-fix lint issues and format the code with ruff
	$(PYTHON) -m ruff check --fix .
	$(PYTHON) -m ruff format .

typecheck: ## Static type check of src/ with mypy
	$(PYTHON) -m mypy src

test: ## Run the test suite
	$(PYTHON) -m pytest -q

cov: ## Run tests with a coverage report (terminal + htmlcov/)
	$(PYTHON) -m pytest -q --cov --cov-report=term-missing --cov-report=html

run: ## Full pipeline: scrape -> clean -> validate -> load -> report (needs Chrome)
	$(PYTHON) -m src.pipeline

run-offline: ## Pipeline without scraping (reuses the newest data/raw/*.csv)
	$(PYTHON) -m src.pipeline --skip-scrape

analytics: ## Build analytics charts/summary from the SQLite database
	$(PYTHON) -m src.analytics

dashboard: ## Launch the Streamlit dashboard
	$(PYTHON) -m streamlit run app/dashboard.py

airflow: ## Run Airflow standalone with ./dags (no example DAGs)
	AIRFLOW__CORE__DAGS_FOLDER="$(CURDIR)/dags" \
	AIRFLOW__CORE__LOAD_EXAMPLES=False \
	$(VENV)/bin/airflow standalone

kafka-up: ## Start the Kafka broker (docker compose)
	$(COMPOSE) -f $(COMPOSE_FILE) up -d

kafka-down: ## Stop the Kafka broker (docker compose)
	$(COMPOSE) -f $(COMPOSE_FILE) down

produce: ## Publish market snapshots to Kafka
	$(PYTHON) -m src.streaming.producer --from-csv $$(ls data/raw/2*.csv | tail -1)

consume: ## Consume market snapshots from Kafka
	$(PYTHON) -m src.streaming.consumer

clean: ## Remove caches, coverage and build artefacts (keeps data/ and venv/)
	find . -path ./$(VENV) -prune -o -type d -name __pycache__ -exec rm -rf {} +
	rm -rf .pytest_cache .ruff_cache .mypy_cache htmlcov .coverage coverage.xml build dist *.egg-info
