import logging
import sys
from pathlib import Path

import pandas as pd

from src.config import get_settings

log = logging.getLogger(__name__)
DATA_DIR = get_settings().data_dir  # CG_DATA_DIR
NUM_COLS = [
    "price",
    "change_1h",
    "change_24h",
    "change_7d",
    "change_30d",
    "volume_24h",
    "market_cap",
    "fdv",
]


def clean(df):
    df = df.copy()

    df["name"] = df["name"].str.strip().str.replace(r"\s+", " ", regex=True)
    df["symbol"] = df["symbol"].str.strip().str.upper()
    df["slug"] = df["slug"].str.strip().str.lower()
    # "" (or only spaces before strip) is a missing value too, so dropna can catch it
    df[["name", "slug"]] = df[["name", "slug"]].replace("", pd.NA)

    for col in NUM_COLS:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df["rank"] = pd.to_numeric(df["rank"], errors="coerce").astype("Int64")
    df["scraped_at"] = pd.to_datetime(df["scraped_at"], utc=True)
    df["snapshot_date"] = df["scraped_at"].dt.date

    before = len(df)

    df = df.dropna(subset=["slug", "price", "rank"])
    df = df[df["price"] > 0]
    df = df.sort_values("rank").drop_duplicates(subset="slug", keep="first")
    log.info("dropped %d rows (missing key fields , bad price or duplicates)", before - len(df))

    return df.reset_index(drop=True)


def run(raw_path):
    raw_path = Path(raw_path)
    df = clean(pd.read_csv(raw_path))
    out = DATA_DIR / "clean" / raw_path.name
    out.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(out, index=False)
    log.info("cleaned %d rows -> %s", len(df), out)
    return out


# ------------------------------------------------------------------ categories

CATEGORY_COLUMNS = [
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
]
CATEGORY_NUM_COLS = ["change_1h", "change_24h", "change_7d", "market_cap", "volume_24h"]
_SUFFIX = {"K": 1e3, "M": 1e6, "B": 1e9, "T": 1e12}


def _to_number(value):
    """'1.2e9', '$1,234.5', '-3.4%', '$1.2B' -> float; anything else -> NaN.

    The scraper prefers data-sort attributes (plain numbers), but falls back
    to the visible text when a cell has none, so formatted text must work too.
    """
    if pd.isna(value):
        return float("nan")
    s = str(value).strip().replace("$", "").replace(",", "").replace("%", "")
    multiplier = 1.0
    if s[-1:].upper() in _SUFFIX:
        multiplier = _SUFFIX[s[-1].upper()]
        s = s[:-1]
    try:
        return float(s) * multiplier
    except ValueError:
        return float("nan")


def _normalize_top_coins(value):
    """' BTC | eth ||' -> 'btc|eth'; empty -> NA."""
    if pd.isna(value):
        return pd.NA
    coins = [c.strip().lower() for c in str(value).split("|") if c.strip()]
    return "|".join(coins) if coins else pd.NA


def clean_categories(df):
    """Clean a raw categories CSV (contract: CATEGORY_COLUMNS) into typed data."""
    df = df.copy()
    for col in CATEGORY_COLUMNS:  # a column the page lacked is still present
        if col not in df.columns:
            df[col] = pd.NA

    df["name"] = df["name"].astype("string").str.strip().str.replace(r"\s+", " ", regex=True)
    df["slug"] = df["slug"].astype("string").str.strip().str.lower()
    df[["name", "slug"]] = df[["name", "slug"]].replace("", pd.NA)
    df["top_coins"] = df["top_coins"].map(_normalize_top_coins).astype("string")

    for col in CATEGORY_NUM_COLS:
        df[col] = df[col].map(_to_number).astype("float64")
    df["rank"] = df["rank"].map(_to_number).round().astype("Int64")
    df["num_coins"] = df["num_coins"].map(_to_number).round().astype("Int64")
    df["scraped_at"] = pd.to_datetime(df["scraped_at"], utc=True, errors="coerce")
    df["snapshot_date"] = df["scraped_at"].dt.date

    before = len(df)
    df = df.dropna(subset=["slug", "name"])
    # best rank first (rows without a rank last), then keep one row per slug
    df = df.sort_values("rank", na_position="last").drop_duplicates(subset="slug", keep="first")
    log.info("categories: dropped %d rows (missing slug/name or duplicates)", before - len(df))

    return df[CATEGORY_COLUMNS + ["snapshot_date"]].reset_index(drop=True)


def run_categories(raw_path):
    """data/raw/categories_YYYY-MM-DD.csv -> data/clean/categories_YYYY-MM-DD.csv"""
    raw_path = Path(raw_path)
    df = clean_categories(pd.read_csv(raw_path, dtype=str, keep_default_na=False))
    out = DATA_DIR / "clean" / raw_path.name
    out.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(out, index=False)
    log.info("cleaned %d categories -> %s", len(df), out)
    return out


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run(sys.argv[1])
