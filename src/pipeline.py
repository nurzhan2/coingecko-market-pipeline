"""Run the CoinGecko pipeline without Airflow.

    python -m src.pipeline                                   # scrape -> clean -> validate -> load -> report
    python -m src.pipeline --skip-scrape --raw data/raw/2026-11-26.csv
    python -m src.pipeline --skip-scrape                     # reuse the newest file in data/raw

The same step functions are used by the Airflow DAG (dags/coingecko_dag.py),
so both entry points log exactly the same information.

Every CLI run is audited: a row in ``pipeline_runs`` (status, row counts,
error) and its data-quality checks in ``quality_results``. All log lines of a
run carry its ``run_id`` (see src/logging_config.py).
"""

import argparse
import logging
import sqlite3
import sys
import uuid
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd

from src import cleaner, loader, quality
from src.config import get_settings
from src.logging_config import bind_run_id, setup_logging

log = logging.getLogger("src.pipeline")  # stable name also under `python -m`

_settings = get_settings()
ROOT = _settings.project_root
RAW_DIR = _settings.raw_dir
DEFAULT_PAGES = _settings.pages
TOP_N = 5


def _csv_rows(path):
    return len(pd.read_csv(path))


def _snapshot_count(db_path):
    db_path = Path(db_path)
    if not db_path.exists():
        return 0
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        return conn.execute("SELECT COUNT(*) FROM market_snapshots").fetchone()[0]
    except sqlite3.OperationalError:  # table not created yet
        return 0
    finally:
        conn.close()


# ---------------------------------------------------------------- steps


def step_scrape(pages=DEFAULT_PAGES):
    from src import scraper  # selenium is only needed for this step

    log.info("[scrape] scraping %d pages from coingecko.com", pages)
    rows = scraper.scrape(pages=pages)
    path = scraper.save_raw(rows)
    log.info("[scrape] done: %d rows -> %s", len(rows), path)
    return Path(path)


def step_clean(raw_path):
    raw_path = Path(raw_path)
    rows_in = _csv_rows(raw_path)
    log.info("[clean] reading %d raw rows from %s", rows_in, raw_path)
    out = cleaner.run(raw_path)
    rows_out = _csv_rows(out)
    log.info(
        "[clean] done: %d rows in, %d rows out (%d dropped) -> %s",
        rows_in,
        rows_out,
        rows_in - rows_out,
        out,
    )
    return Path(out)


def step_validate(clean_path, db_path=None, run_id=None):
    """Quality gate. With ``run_id`` the check results are also stored in ``quality_results``."""
    log.info("[validate] checking %s", clean_path)
    if run_id is not None:
        report = quality.check(pd.read_csv(clean_path))
        _record_quality(db_path or loader.DB_PATH, run_id, quality.to_results(report))
    quality.validate(clean_path)
    log.info("[validate] passed: %s", clean_path)
    return Path(clean_path)


def step_load(clean_path, db_path=loader.DB_PATH):
    db_path = Path(db_path)
    rows_in = _csv_rows(clean_path)
    before = _snapshot_count(db_path)
    log.info("[load] upserting %d rows from %s into %s", rows_in, clean_path, db_path)
    loader.run(clean_path, db_path)
    after = _snapshot_count(db_path)
    log.info(
        "[load] done: market_snapshots %d -> %d rows (%d new, %d updated in place)",
        before,
        after,
        after - before,
        rows_in - (after - before),
    )
    return db_path


# ---------------------------------------------------------------- report


def summarize(db_path=loader.DB_PATH, top_n=TOP_N):
    """Query the database and return a small JSON-friendly summary dict."""
    conn = sqlite3.connect(f"file:{Path(db_path)}?mode=ro", uri=True)
    try:
        per_date = conn.execute(
            "SELECT snapshot_date, COUNT(*) FROM market_snapshots GROUP BY snapshot_date ORDER BY snapshot_date"
        ).fetchall()
        total = conn.execute("SELECT COUNT(*) FROM market_snapshots").fetchone()[0]
        coins = conn.execute("SELECT COUNT(*) FROM coins").fetchone()[0]
        latest = per_date[-1][0] if per_date else None
        top_mcap = conn.execute(
            "SELECT s.rank, c.name, c.symbol, s.price, s.market_cap "
            "FROM market_snapshots s JOIN coins c ON c.id = s.coin_id "
            "WHERE s.snapshot_date = ? AND s.market_cap IS NOT NULL "
            "ORDER BY s.market_cap DESC LIMIT ?",
            (latest, top_n),
        ).fetchall()
        gainers = conn.execute(
            "SELECT s.rank, c.name, c.symbol, s.price, s.change_24h "
            "FROM market_snapshots s JOIN coins c ON c.id = s.coin_id "
            "WHERE s.snapshot_date = ? AND s.change_24h IS NOT NULL "
            "ORDER BY s.change_24h DESC LIMIT ?",
            (latest, top_n),
        ).fetchall()
    finally:
        conn.close()
    return {
        "db_path": str(db_path),
        "snapshots_per_date": [list(r) for r in per_date],
        "total_rows": total,
        "coins": coins,
        "latest_date": latest,
        "top_market_cap": [list(r) for r in top_mcap],
        "top_gainers_24h": [list(r) for r in gainers],
    }


def format_summary(s):
    lines = [
        "=" * 64,
        f"PIPELINE REPORT  db={s['db_path']}",
        "=" * 64,
        f"total market_snapshots rows: {s['total_rows']}   distinct coins: {s['coins']}",
        f"snapshots per date ({len(s['snapshots_per_date'])} dates):",
    ]
    lines += [f"  {d}: {n} rows" for d, n in s["snapshots_per_date"]]
    lines.append(f"top {len(s['top_market_cap'])} by market cap on {s['latest_date']}:")
    lines += [
        f"  #{rank:<4} {name[:22]:<22} {sym:<8} price={price:>14,.4f}  mcap=${mcap / 1e9:>10,.2f}B"
        for rank, name, sym, price, mcap in s["top_market_cap"]
    ]
    lines.append(f"top {len(s['top_gainers_24h'])} gainers 24h on {s['latest_date']}:")
    lines += [
        f"  #{rank:<4} {name[:22]:<22} {sym:<8} price={price:>14,.6f}  24h={ch:+8.2f}%"
        for rank, name, sym, price, ch in s["top_gainers_24h"]
    ]
    lines.append("=" * 64)
    return "\n".join(lines)


def step_report(db_path=loader.DB_PATH):
    db_path = Path(db_path)
    if not db_path.exists():
        raise FileNotFoundError(f"database not found: {db_path}")
    summary = summarize(db_path)
    if not summary["total_rows"]:
        raise ValueError(f"no rows in market_snapshots of {db_path}")
    log.info("[report]\n%s", format_summary(summary))
    return summary


# ---------------------------------------------------------------- audit


def day_counts(summary):
    """rows_raw / rows_clean / rows_loaded of the latest snapshot day (for the audit row)."""
    day = summary.get("latest_date")
    counts = {}
    for key, folder in (("rows_raw", _settings.raw_dir), ("rows_clean", _settings.clean_dir)):
        path = Path(folder) / f"{day}.csv"
        if day and path.exists():
            counts[key] = _csv_rows(path)
    if summary.get("snapshots_per_date"):
        counts["rows_loaded"] = summary["snapshots_per_date"][-1][1]
    return counts


def new_run_id(prefix="cli"):
    """Unique, sortable id: ``cli__20261210T120000Z__1a2b3c4d``."""
    return f"{prefix}__{datetime.now(UTC):%Y%m%dT%H%M%SZ}__{uuid.uuid4().hex[:8]}"


def _with_db(db_path, fn):
    conn = loader.connect(db_path)
    try:
        loader.init_db(conn)
        return fn(conn)
    finally:
        conn.close()


def audit_start(db_path, run_id, source):
    _with_db(db_path, lambda c: loader.start_run(c, run_id, source))


def audit_finish(db_path, run_id, status, **counts):
    _with_db(db_path, lambda c: loader.finish_run(c, run_id, status, **counts))


def _record_quality(db_path, run_id, results):
    n = _with_db(db_path, lambda c: loader.save_quality_results(c, run_id, results))
    log.info("[validate] stored %d quality results for run %s", n, run_id)


# ---------------------------------------------------------------- CLI


def latest_raw(raw_dir=RAW_DIR):
    # categories_*.csv lives in the same folder; only the market files are YYYY-MM-DD.csv
    files = sorted(p for p in Path(raw_dir).glob("*.csv") if p.name[:4].isdigit())
    if not files:
        raise FileNotFoundError(f"no raw CSV files in {raw_dir}")
    return files[-1]


def run(skip_scrape=False, raw_path=None, db_path=loader.DB_PATH, pages=DEFAULT_PAGES, run_id=None):
    """Run every step; the run is recorded in ``pipeline_runs`` (status, row counts, error)."""
    run_id = run_id or new_run_id()
    db_path = Path(db_path)
    with bind_run_id(run_id):
        audit_start(db_path, run_id, "cli")
        counts = {}
        try:
            if skip_scrape or raw_path:
                raw_path = Path(raw_path) if raw_path else latest_raw()
                if not raw_path.exists():
                    raise FileNotFoundError(f"raw file not found: {raw_path}")
                log.info("[scrape] skipped, using existing raw file %s", raw_path)
            else:
                raw_path = step_scrape(pages)
            counts["rows_raw"] = _csv_rows(raw_path)
            clean_path = step_clean(raw_path)
            counts["rows_clean"] = _csv_rows(clean_path)
            step_validate(clean_path, db_path, run_id)
            step_load(clean_path, db_path)
            counts["rows_loaded"] = counts["rows_clean"]
            summary = step_report(db_path)
        except Exception as e:
            audit_finish(db_path, run_id, "failed", error=e, **counts)
            raise
        audit_finish(db_path, run_id, "success", **counts)
        summary["run_id"] = run_id
        return summary


def parse_args(argv=None):
    p = argparse.ArgumentParser(prog="python -m src.pipeline", description=__doc__.split("\n\n")[0])
    p.add_argument(
        "--skip-scrape", action="store_true", help="do not launch Chrome; reuse a raw CSV"
    )
    p.add_argument(
        "--raw",
        type=Path,
        help="raw CSV to start from (implies --skip-scrape; default: newest in data/raw)",
    )
    p.add_argument(
        "--db",
        type=Path,
        default=loader.DB_PATH,
        help=f"SQLite database (default: {loader.DB_PATH})",
    )
    p.add_argument(
        "--pages",
        type=int,
        default=DEFAULT_PAGES,
        help=f"pages to scrape, 100 coins each (default: {DEFAULT_PAGES})",
    )
    return p.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    try:
        run(skip_scrape=args.skip_scrape, raw_path=args.raw, db_path=args.db, pages=args.pages)
    except (ValueError, FileNotFoundError) as e:
        log.error("pipeline failed: %s", e)
        return 1
    log.info("pipeline finished successfully")
    return 0


if __name__ == "__main__":
    setup_logging()
    sys.exit(main())
