"""Load cleaned CoinGecko data into SQLite (data/output.db).

Public API
    connect(db_path)                     open a connection with foreign keys on
    init_db(conn)                        create / migrate tables + views (sql/*.sql)
    load(df, conn)                       upsert a clean coins snapshot
    run(clean_path, db_path)             init_db + load a clean coins CSV
    load_categories(df, conn)            upsert a categories snapshot + coin links
    run_categories(clean_path, db_path)  init_db + load a categories CSV
    start_run / finish_run               pipeline_runs audit rows
    save_quality_results                 quality_results rows of one run

Design choices
    * Idempotency: every write is an UPSERT on a natural key
      (slug, or (id, snapshot_date)), so re-running a day never duplicates.
    * Atomicity: every write function uses ``with conn:``, which commits on
      success and rolls back on any exception, so a failed load leaves the
      database exactly as it was.
    * The SQL lives in sql/schema.sql and sql/views.sql; this module only
      applies it and moves rows.
"""

import json
import logging
import math
import sqlite3
import sys
from datetime import UTC, date, datetime
from pathlib import Path

import numpy as np
import pandas as pd

from src.config import get_settings

log = logging.getLogger(__name__)

# Paths come from the central Settings (CG_* env vars / .env), see src/config.py.
_settings = get_settings()
ROOT = _settings.project_root
DB_PATH = _settings.db_path
SCHEMA = _settings.schema_path
VIEWS = _settings.views_path

# Stored in the database header via PRAGMA user_version.
# 0 = never initialised by init_db (v1 schema.sql only), 2 = this schema.
SCHEMA_VERSION = 2

SNAP_COLS = [
    "rank",
    "price",
    "change_1h",
    "change_24h",
    "change_7d",
    "change_30d",
    "volume_24h",
    "market_cap",
    "fdv",
]

# Contract of data/clean/categories_<date>.csv (written by the categories scraper).
CATEGORY_CSV_COLS = [
    "rank",
    "name",
    "slug",
    "top_coins",
    "change_1h",
    "change_24h",
    "change_7d",
    "market_cap",
    "volume_24h",
    "num_coins",
    "scraped_at",
    "snapshot_date",
]
CATEGORY_METRICS = [
    "rank",
    "market_cap",
    "volume_24h",
    "change_1h",
    "change_24h",
    "change_7d",
    "num_coins",
]
TOP_COINS_SEP = "|"

RUN_SOURCES = ("airflow", "cli")
FINAL_STATUSES = ("success", "failed")
# quality.py talks about "hard"/"soft" rules; the table stores error/warning/info.
SEVERITY_ALIASES = {
    "error": "error",
    "hard": "error",
    "fail": "error",
    "critical": "error",
    "warning": "warning",
    "warn": "warning",
    "soft": "warning",
    "info": "info",
}
MAX_ERROR_LEN = 4000  # keep the audit table small: a traceback head is enough


# ---------------------------------------------------------------- SQL

COIN_UPSERT = (
    "INSERT INTO coins (slug, name, symbol) VALUES (?, ?, ?) "
    # slug already known -> keep its id, refresh name/symbol (handles renames)
    "ON CONFLICT(slug) DO UPDATE SET name = excluded.name, symbol = excluded.symbol"
)

# ON CONFLICT DO UPDATE instead of INSERT OR REPLACE: REPLACE deletes the old
# row and inserts a new one (new rowid, fires ON DELETE actions); an upsert
# updates the existing row in place. Same end result, no side effects.
SNAPSHOT_UPSERT = (
    "INSERT INTO market_snapshots "
    "(coin_id, snapshot_date, scraped_at, rank, price, change_1h, change_24h, "
    "change_7d, change_30d, volume_24h, market_cap, fdv) "
    "VALUES ((SELECT id FROM coins WHERE slug = ?), ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
    "ON CONFLICT(coin_id, snapshot_date) DO UPDATE SET "
    "scraped_at = excluded.scraped_at, rank = excluded.rank, price = excluded.price, "
    "change_1h = excluded.change_1h, change_24h = excluded.change_24h, "
    "change_7d = excluded.change_7d, change_30d = excluded.change_30d, "
    "volume_24h = excluded.volume_24h, market_cap = excluded.market_cap, fdv = excluded.fdv"
)

CATEGORY_UPSERT = (
    "INSERT INTO categories (slug, name) VALUES (?, ?) "
    "ON CONFLICT(slug) DO UPDATE SET name = excluded.name"
)

CATEGORY_SNAPSHOT_UPSERT = (
    "INSERT INTO category_snapshots "
    "(category_id, snapshot_date, scraped_at, rank, market_cap, volume_24h, "
    "change_1h, change_24h, change_7d, num_coins) "
    "VALUES ((SELECT id FROM categories WHERE slug = ?), ?, ?, ?, ?, ?, ?, ?, ?, ?) "
    "ON CONFLICT(category_id, snapshot_date) DO UPDATE SET "
    "scraped_at = excluded.scraped_at, rank = excluded.rank, "
    "market_cap = excluded.market_cap, volume_24h = excluded.volume_24h, "
    "change_1h = excluded.change_1h, change_24h = excluded.change_24h, "
    "change_7d = excluded.change_7d, num_coins = excluded.num_coins"
)

# The bridge is refreshed with delete-then-insert per (category, day): if a
# category is re-scraped the same day with a different top-coin list, stale
# links disappear. Both statements run in the same transaction.
LINKS_DELETE = (
    "DELETE FROM coin_categories "
    "WHERE category_id = (SELECT id FROM categories WHERE slug = ?) AND snapshot_date = ?"
)
# INSERT ... SELECT ... WHERE c.slug = ?: a slug that is not in coins makes the
# SELECT return no row, so unknown coins are skipped without any Python lookup.
LINKS_INSERT = (
    "INSERT INTO coin_categories (coin_id, category_id, snapshot_date) "
    "SELECT c.id, (SELECT id FROM categories WHERE slug = ?), ? "
    "FROM coins AS c WHERE c.slug = ?"
)


# ---------------------------------------------------------------- helpers


def _utcnow():
    return datetime.now(UTC).isoformat(timespec="seconds")


def _py(value):
    """Convert one pandas/numpy value into something sqlite3 can bind."""
    if value is None or value is pd.NA or value is pd.NaT:
        return None
    if isinstance(value, np.generic):  # numpy int64/float64/bool_ -> Python
        value = value.item()
    if isinstance(value, float) and math.isnan(value):
        return None
    if isinstance(value, (datetime, date)):  # pd.Timestamp is a datetime
        return str(value)  # '2026-11-26 16:34:14+00:00' / '2026-11-26', same as the CSV
    return value


def _records(df, cols):
    """Rows of ``df[cols]`` as lists of plain Python values (NaN -> None)."""
    return [[_py(v) for v in row] for row in df[cols].itertuples(index=False, name=None)]


def _int_or_none(value):
    value = _py(value)
    return None if value is None else int(value)


def _split_top_coins(value):
    """'bitcoin|ethereum|' -> ['bitcoin', 'ethereum'] (deduplicated, order kept)."""
    value = _py(value)
    if value is None:
        return []
    slugs = (s.strip().lower() for s in str(value).split(TOP_COINS_SEP))
    return list(dict.fromkeys(s for s in slugs if s))


def _prepare_categories(df):
    """Light normalisation of a categories frame so it binds cleanly."""
    missing = [c for c in ("slug", "name", "scraped_at", "snapshot_date") if c not in df.columns]
    if missing:
        raise ValueError(f"categories data is missing columns: {', '.join(missing)}")
    df = df.copy()
    for col in CATEGORY_CSV_COLS:
        if col not in df.columns:  # optional columns may be absent -> NULL
            df[col] = None

    df["slug"] = df["slug"].astype("string").str.strip().str.lower()
    df["name"] = df["name"].astype("string").str.strip().fillna(df["slug"])
    df = df[df["slug"].notna() & (df["slug"] != "")]

    for col in CATEGORY_METRICS:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    for col in ("rank", "num_coins"):
        df[col] = df[col].round().astype("Int64")

    # 'YYYY-MM-DD' whatever came in (str, date, Timestamp); fall back to scraped_at
    snap = pd.to_datetime(df["snapshot_date"], errors="coerce")
    scraped = pd.to_datetime(df["scraped_at"], errors="coerce", utc=True)
    df["snapshot_date"] = snap.dt.strftime("%Y-%m-%d").fillna(scraped.dt.strftime("%Y-%m-%d"))

    # one row per category per day, best rank wins
    df = df.sort_values("rank", na_position="last")
    return df.drop_duplicates(subset=["slug", "snapshot_date"], keep="first").reset_index(drop=True)


# ---------------------------------------------------------------- setup


def connect(db_path=DB_PATH):
    """Open ``db_path`` with foreign keys enforced and a 30 s busy timeout."""
    db_path = Path(db_path)
    if str(db_path) != ":memory:":
        db_path.parent.mkdir(parents=True, exist_ok=True)
    # timeout: wait for another writer (e.g. a parallel Airflow task) instead
    # of failing immediately with "database is locked"
    conn = sqlite3.connect(db_path, timeout=30)
    # SQLite enforces REFERENCES only when this is ON, per connection
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def init_db(conn):
    """Create or migrate the database: schema.sql + views.sql in one transaction.

    Safe to call on every run: all DDL is IF NOT EXISTS / DROP VIEW IF EXISTS.
    On a v1 database (user_version 0) it adds the new tables, indexes and
    views without touching existing rows, then stamps user_version.
    Returns the schema version now stored in the database.
    """
    current = conn.execute("PRAGMA user_version").fetchone()[0]
    if current > SCHEMA_VERSION:
        raise RuntimeError(
            f"database schema v{current} is newer than this code (v{SCHEMA_VERSION}); update the code"
        )
    if conn.in_transaction:  # journal_mode / foreign_keys cannot change mid-transaction
        conn.commit()

    # WAL (write-ahead log): readers (report task, dashboard) do not block the
    # writer and vice versa; the setting is stored in the file, so it persists.
    try:
        mode = conn.execute("PRAGMA journal_mode = WAL").fetchone()[0]
        log.debug("journal_mode = %s", mode)  # 'memory' for :memory: databases
    except sqlite3.OperationalError as e:  # another connection holds a lock
        log.warning("could not switch to WAL mode (%s); keeping current journal mode", e)
    conn.execute("PRAGMA foreign_keys = ON")

    # One explicit transaction around all DDL: SQLite DDL is transactional,
    # so either the whole migration (tables, indexes, views, version) lands or
    # none of it does.
    script = (
        "BEGIN;\n"
        f"{SCHEMA.read_text(encoding='utf-8')}\n"
        f"{VIEWS.read_text(encoding='utf-8')}\n"
        f"PRAGMA user_version = {SCHEMA_VERSION};\n"
        "COMMIT;\n"
    )
    try:
        conn.executescript(script)
    except Exception:
        if conn.in_transaction:
            conn.rollback()
        raise
    if current != SCHEMA_VERSION:
        log.info("database schema migrated v%d -> v%d", current, SCHEMA_VERSION)
    return SCHEMA_VERSION


# ---------------------------------------------------------------- coins


def load(df, conn, replace_day=False):
    """Upsert a clean coins snapshot: ``coins`` by slug, ``market_snapshots``
    by (coin_id, snapshot_date). One transaction. Returns the number of rows.

    ``replace_day=True`` is for a COMPLETE daily snapshot (the CSV/Airflow path):
    rows of the same snapshot_date whose coin is not in ``df`` are deleted, so a
    re-scrape on the same day leaves exactly the new top-N (a coin that dropped
    out of the top 300 does not linger). The Kafka consumer loads a day in
    several micro-batches and therefore keeps the default ``False``.
    """
    coins = _records(df, ["slug", "name", "symbol"])
    snaps = _records(df, ["slug", "snapshot_date", "scraped_at", *SNAP_COLS])

    with conn:  # commit on success, rollback on error
        conn.executemany(COIN_UPSERT, coins)  # coins first: snapshots look up their id
        conn.executemany(SNAPSHOT_UPSERT, snaps)
        if replace_day:
            for day, slugs in df.groupby(df["snapshot_date"].astype(str))["slug"]:
                keep = list(slugs.astype(str))
                marks = ",".join("?" * len(keep))
                removed = conn.execute(
                    "DELETE FROM market_snapshots WHERE snapshot_date = ? AND coin_id NOT IN "
                    f"(SELECT id FROM coins WHERE slug IN ({marks}))",
                    [day, *keep],
                ).rowcount
                if removed:
                    log.info(
                        "replaced day %s: removed %d coins no longer in the snapshot", day, removed
                    )
    return len(snaps)


def run(clean_path, db_path=DB_PATH):
    """Initialise/migrate ``db_path`` and load the clean CSV. Returns rows loaded."""
    df = pd.read_csv(clean_path)
    conn = connect(db_path)
    try:
        init_db(conn)
        loaded = load(df, conn, replace_day=True)  # a clean CSV is a full daily snapshot
        total = conn.execute("SELECT COUNT(*) FROM market_snapshots").fetchone()[0]
        log.info("loaded %d rows, market_snapshots total: %d", loaded, total)
        return loaded
    finally:
        conn.close()


# ---------------------------------------------------------------- categories


def load_categories(df, conn):
    """Upsert a categories snapshot and rebuild its coin links.

    ``df`` follows CATEGORY_CSV_COLS; ``top_coins`` is a '|'-joined list of
    coin slugs (may be empty). Only coins already present in ``coins`` are
    linked, so load the coins snapshot first. One transaction.
    Returns the number of category rows loaded.
    """
    df = _prepare_categories(df)
    cats = _records(df, ["slug", "name"])
    snaps = _records(df, ["slug", "snapshot_date", "scraped_at", *CATEGORY_METRICS])
    keys = _records(df, ["slug", "snapshot_date"])
    links = [
        (cat_slug, snapshot_date, coin_slug)
        for cat_slug, snapshot_date, top in df[["slug", "snapshot_date", "top_coins"]].itertuples(
            index=False, name=None
        )
        for coin_slug in _split_top_coins(top)
    ]

    with conn:
        conn.executemany(CATEGORY_UPSERT, cats)
        conn.executemany(CATEGORY_SNAPSHOT_UPSERT, snaps)
        conn.executemany(LINKS_DELETE, keys)
        linked = conn.executemany(LINKS_INSERT, links).rowcount if links else 0

    log.info(
        "loaded %d categories, linked %d of %d listed top coins (others are not in coins)",
        len(snaps),
        linked,
        len(links),
    )
    return len(snaps)


def run_categories(clean_path, db_path=DB_PATH):
    """Initialise/migrate ``db_path`` and load a categories CSV. Returns rows loaded."""
    df = pd.read_csv(clean_path, dtype={"top_coins": "string", "slug": "string"})
    conn = connect(db_path)
    try:
        init_db(conn)
        loaded = load_categories(df, conn)
        total = conn.execute("SELECT COUNT(*) FROM category_snapshots").fetchone()[0]
        log.info("category_snapshots total: %d", total)
        return loaded
    finally:
        conn.close()


# ---------------------------------------------------------------- audit


def start_run(conn, run_id, source):
    """Insert (or restart) a ``pipeline_runs`` row with status 'running'.

    Upsert on run_id: an Airflow retry reuses the same run_id, so the row is
    reset instead of failing on the primary key. Returns ``run_id``.
    """
    if source not in RUN_SOURCES:
        raise ValueError(f"source must be one of {RUN_SOURCES}, got {source!r}")
    with conn:
        conn.execute(
            "INSERT INTO pipeline_runs (run_id, source, started_at, status) "
            "VALUES (?, ?, ?, 'running') "
            "ON CONFLICT(run_id) DO UPDATE SET "
            "source = excluded.source, started_at = excluded.started_at, status = 'running', "
            "finished_at = NULL, rows_raw = NULL, rows_clean = NULL, rows_loaded = NULL, error = NULL",
            (str(run_id), source, _utcnow()),
        )
    return run_id


def finish_run(conn, run_id, status, rows_raw=None, rows_clean=None, rows_loaded=None, error=None):
    """Close a run: set status ('success' | 'failed'), finished_at and counters.

    A counter left as None keeps the value already stored (COALESCE), so the
    counters can also be filled step by step. ``error`` may be a string or an
    exception. Returns False (and logs a warning) if the run_id is unknown,
    so a failure callback never raises a second error of its own.
    """
    if status not in FINAL_STATUSES:
        raise ValueError(f"status must be one of {FINAL_STATUSES}, got {status!r}")
    if isinstance(error, BaseException):
        error = f"{type(error).__name__}: {error}"
    if error is not None:
        error = str(error)[:MAX_ERROR_LEN]

    with conn:
        cur = conn.execute(
            "UPDATE pipeline_runs SET status = ?, finished_at = ?, "
            "rows_raw = COALESCE(?, rows_raw), rows_clean = COALESCE(?, rows_clean), "
            "rows_loaded = COALESCE(?, rows_loaded), error = ? "
            "WHERE run_id = ?",
            (
                status,
                _utcnow(),
                _int_or_none(rows_raw),
                _int_or_none(rows_clean),
                _int_or_none(rows_loaded),
                error,
                str(run_id),
            ),
        )
    if cur.rowcount == 0:
        log.warning("finish_run: unknown run_id %r (start_run was not called)", run_id)
        return False
    return True


def save_quality_results(conn, run_id, results):
    """Store the data-quality checks of one run in ``quality_results``.

    ``results``: iterable of dicts {check_name, passed, severity, details}.
    severity accepts error/warning/info (and the aliases hard/soft/warn);
    details may be any JSON-serialisable value. The run's previous results
    are replaced, so saving twice keeps one set. Returns the number of rows.
    """
    rows = {}
    for r in results:
        severity = SEVERITY_ALIASES.get(str(r.get("severity", "error")).lower())
        if severity is None:
            raise ValueError(
                f"unknown severity {r.get('severity')!r} for check {r.get('check_name')!r}"
            )
        details = r.get("details")
        if details is not None and not isinstance(details, str):
            details = json.dumps(details, default=str, ensure_ascii=False)
        # keyed by name: a duplicated check keeps its last result, never fails the PK
        rows[str(r["check_name"])] = (
            str(run_id),
            str(r["check_name"]),
            int(bool(r["passed"])),
            severity,
            details,
        )

    with conn:
        # explicit check: gives a clear message even when foreign_keys is OFF
        if (
            conn.execute("SELECT 1 FROM pipeline_runs WHERE run_id = ?", (str(run_id),)).fetchone()
            is None
        ):
            raise ValueError(f"unknown run_id {run_id!r}: call start_run() first")
        conn.execute("DELETE FROM quality_results WHERE run_id = ?", (str(run_id),))
        conn.executemany(
            "INSERT INTO quality_results (run_id, check_name, passed, severity, details) "
            "VALUES (?, ?, ?, ?, ?)",
            list(rows.values()),
        )
    return len(rows)


if __name__ == "__main__":
    # python -m src.loader data/clean/<date>.csv               load coins
    # python -m src.loader --categories data/clean/<file>.csv  load categories
    # python -m src.loader --init [db_path]                    create/migrate only
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = sys.argv[1:]
    if args[:1] == ["--init"]:
        c = connect(args[1] if len(args) > 1 else DB_PATH)
        try:
            print(f"schema version {init_db(c)}")
        finally:
            c.close()
    elif args[:1] == ["--categories"]:
        run_categories(args[1])
    else:
        run(args[0])
