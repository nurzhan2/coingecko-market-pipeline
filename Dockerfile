# syntax=docker/dockerfile:1.7
#
# CoinGecko market pipeline image.
#   docker build -t coingecko-pipeline .
#   docker run --rm -v "$PWD/data:/app/data" coingecko-pipeline                 # offline run (default)
#   docker run --rm -v "$PWD/data:/app/data" coingecko-pipeline python -m src.pipeline   # live scrape
#
# Stage 1 builds wheels for every dependency (needs a compiler for any sdist);
# stage 2 is a slim runtime with Google Chrome for Selenium and no build tools.

ARG PYTHON_VERSION=3.12
ARG AIRFLOW_VERSION=3.3.2

# --------------------------------------------------------------------------- #
# builder
# --------------------------------------------------------------------------- #
FROM python:${PYTHON_VERSION}-slim AS builder
ARG PYTHON_VERSION
ARG AIRFLOW_VERSION

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN apt-get update \
 && apt-get install -y --no-install-recommends build-essential \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /build
COPY requirements.txt requirements-airflow.txt ./

# Airflow first, with its official constraints; then the remaining pins.
# (AIRFLOW_VERSION must match the pin in requirements-airflow.txt.)
RUN python -m venv /opt/venv \
 && /opt/venv/bin/pip install --upgrade pip \
 && /opt/venv/bin/pip install -r requirements-airflow.txt \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt" \
 && /opt/venv/bin/pip install -r requirements.txt

# --------------------------------------------------------------------------- #
# runtime
# --------------------------------------------------------------------------- #
FROM python:${PYTHON_VERSION}-slim AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app \
    PATH="/opt/venv/bin:${PATH}" \
    AIRFLOW_HOME=/app/airflow \
    AIRFLOW__CORE__DAGS_FOLDER=/app/dags \
    AIRFLOW__CORE__LOAD_EXAMPLES=False

# Google Chrome stable (Selenium Manager resolves the matching chromedriver at runtime).
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl gnupg \
 && install -d -m 0755 /etc/apt/keyrings \
 && curl -fsSL https://dl.google.com/linux/linux_signing_key.pub \
      | gpg --dearmor -o /etc/apt/keyrings/google-chrome.gpg \
 && echo "deb [arch=amd64 signed-by=/etc/apt/keyrings/google-chrome.gpg] https://dl.google.com/linux/chrome/deb/ stable main" \
      > /etc/apt/sources.list.d/google-chrome.list \
 && apt-get update \
 && apt-get install -y --no-install-recommends google-chrome-stable fonts-liberation \
 && apt-get purge -y --auto-remove gnupg \
 && rm -rf /var/lib/apt/lists/*

# Non-root user.
RUN groupadd --system --gid 1000 app \
 && useradd --system --uid 1000 --gid app --create-home --home-dir /home/app app

COPY --from=builder /opt/venv /opt/venv

WORKDIR /app
COPY --chown=app:app src/  ./src/
COPY --chown=app:app sql/  ./sql/
COPY --chown=app:app dags/ ./dags/
# Seed snapshot so the default offline run works without network access.
COPY --chown=app:app data/raw/ ./data/raw/
RUN mkdir -p /app/data/clean /app/airflow && chown -R app:app /app/data /app/airflow

USER app

VOLUME ["/app/data"]

# Offline run: clean -> validate -> load -> report using the newest data/raw/*.csv.
CMD ["python", "-m", "src.pipeline", "--skip-scrape"]
