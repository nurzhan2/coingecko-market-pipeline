"""Shared fixtures. Nothing here touches the network or launches Chrome."""

import sqlite3
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent
SCHEMA = ROOT / "sql" / "schema.sql"
REAL_RAW = ROOT / "data" / "raw" / "2026-11-26.csv"
REAL_CLEAN = ROOT / "data" / "clean" / "2026-11-26.csv"

RAW_COLUMNS = [
    "rank",
    "name",
    "symbol",
    "slug",
    "price",
    "change_1h",
    "change_24h",
    "change_7d",
    "change_30d",
    "volume_24h",
    "market_cap",
    "fdv",
    "scraped_at",
]


def raw_row(rank, slug, price="1.5", **overrides):
    """One raw row as the scraper writes it: every value is a string."""
    row = {
        "rank": str(rank),
        "name": slug.title(),
        "symbol": slug[:3],
        "slug": slug,
        "price": price,
        "change_1h": "0.1",
        "change_24h": "1.2",
        "change_7d": "-3.4",
        "change_30d": "5.6",
        "volume_24h": "1000000",
        "market_cap": "50000000",
        "fdv": "60000000",
        "scraped_at": "2026-11-26T16:34:14+00:00",
    }
    row.update(overrides)
    return row


@pytest.fixture
def make_raw():
    def _make(rows):
        return pd.DataFrame(rows, columns=RAW_COLUMNS)

    return _make


@pytest.fixture
def make_clean():
    """Build a valid clean frame of ``n`` coins (as read back from the clean CSV)."""

    def _make(n=250):
        return pd.DataFrame(
            {
                "rank": range(1, n + 1),
                "name": [f"Coin {i}" for i in range(1, n + 1)],
                "symbol": [f"C{i}" for i in range(1, n + 1)],
                "slug": [f"coin-{i}" for i in range(1, n + 1)],
                "price": [1.0 + i for i in range(n)],
                "change_1h": 0.1,
                "change_24h": 1.0,
                "change_7d": -2.0,
                "change_30d": 3.0,
                "volume_24h": 1e6,
                "market_cap": [1e9 - i for i in range(n)],
                "fdv": 2e9,
                "scraped_at": "2026-11-26 16:34:14+00:00",
                "snapshot_date": "2026-11-26",
            }
        )

    return _make


@pytest.fixture
def db(tmp_path):
    """Fresh SQLite database in tmp_path with sql/schema.sql applied."""
    conn = sqlite3.connect(tmp_path / "test.db")
    conn.execute("PRAGMA foreign_keys = ON")
    conn.executescript(SCHEMA.read_text())
    yield conn
    conn.close()


@pytest.fixture
def real_clean_path():
    if not REAL_CLEAN.exists():
        pytest.skip(f"{REAL_CLEAN} not present")
    return REAL_CLEAN


@pytest.fixture
def real_raw_path():
    if not REAL_RAW.exists():
        pytest.skip(f"{REAL_RAW} not present")
    return REAL_RAW
