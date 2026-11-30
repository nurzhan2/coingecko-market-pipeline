"""Read-only access to the pipeline's SQLite database.

Everything here is plain Python (no Streamlit), so it can be imported and
tested on its own. The dashboard wraps these functions in st.cache_data.

The connection is opened with the URI form `file:...?mode=ro`, so the
dashboard can never modify data/output.db, even by accident.
"""

import os
import sqlite3
from pathlib import Path
from urllib.parse import quote

import pandas as pd

from src.config import get_settings

ROOT = Path(__file__).resolve().parent.parent
_settings = get_settings()  # central config: CG_DB_PATH, CG_DATA_DIR, ...
# COINGECKO_DB is kept as a backwards-compatible override for the dashboard only
DB_PATH = Path(os.environ.get("COINGECKO_DB", _settings.db_path))
RAW_DIR = _settings.raw_dir
CLEAN_DIR = _settings.clean_dir


def connect(db_path=DB_PATH):
    """Open a read-only connection. Raises sqlite3.OperationalError if missing."""
    uri = f"file:{quote(Path(db_path).as_posix())}?mode=ro"
    # timeout: wait (instead of failing) while the loader holds a write lock.
    return sqlite3.connect(uri, uri=True, timeout=10)


def query(sql, params=(), db_path=DB_PATH):
    """Run one SELECT and return the result as a DataFrame."""
    conn = connect(db_path)
    try:
        return pd.read_sql_query(sql, conn, params=tuple(params))
    finally:
        conn.close()


SQL_OBJECTS = """SELECT type, name
FROM sqlite_master
WHERE type IN ('table', 'view')
  AND name NOT LIKE 'sqlite_%'
ORDER BY type, name;"""


def objects(db_path=DB_PATH):
    """{name: 'table' | 'view'} for every user table and view in the database."""
    df = query(SQL_OBJECTS, db_path=db_path)
    return dict(zip(df["name"], df["type"], strict=False))


def row_counts(names, db_path=DB_PATH):
    """COUNT(*) of each table/view. Names come from sqlite_master, never from users."""
    conn = connect(db_path)
    rows = []
    try:
        for name in names:
            try:
                n = conn.execute(f'SELECT COUNT(*) FROM "{name}"').fetchone()[0]
            except sqlite3.Error as exc:  # e.g. a view referencing a missing table
                n = None
                name = f"{name} (error: {exc})"
            rows.append((name, n))
    finally:
        conn.close()
    return rows


def csv_rows(folder):
    """{date: row count} for every <date>.csv in a data folder (raw or clean)."""
    out = {}
    if not folder.is_dir():
        return out
    for path in sorted(folder.glob("*.csv")):
        try:
            with path.open("rb") as f:
                lines = sum(1 for line in f if line.strip())
            out[path.stem] = max(lines - 1, 0)  # minus header
        except OSError:
            continue
    return out
