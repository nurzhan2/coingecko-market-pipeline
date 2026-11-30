"""Data-quality checks for the cleaned CoinGecko snapshot.

``check(df)`` builds a report dict; ``validate(clean_path)`` logs it and raises
``ValueError`` when a *hard* rule is broken. Soft rules only produce warnings,
so a normal market day (a few rank gaps, some zero-volume coins, a token that
pumped 500%) still passes.

Hard rules (unchanged from the original inline DAG check):
    * at least MIN_ROWS rows
    * no duplicate slugs
    * no duplicate ranks
    * no non-positive prices
"""

import logging
import sys
from typing import Any

import pandas as pd

from src.config import get_settings

log = logging.getLogger(__name__)

MIN_ROWS = get_settings().min_rows  # CG_MIN_ROWS, default 200 (assignment minimum)
REQUIRED_COLS = ["rank", "slug", "price"]
EXPECTED_COLS = [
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
    "snapshot_date",
]
# soft thresholds
MIN_MARKET_CAP_SHARE = 0.95  # share of rows that should have a market cap
EXTREME_CHANGE_24H = 100.0  # |change_24h| above this (in %) is flagged
MAX_ZERO_VOLUME_SHARE = 0.20  # more zero-volume rows than this is suspicious
SAMPLE = 10  # how many offending values to keep in the report


def _num(df, col):
    if col not in df.columns:
        return pd.Series(dtype="float64")
    return pd.to_numeric(df[col], errors="coerce")


def _sample(values):
    out: list[object] = []
    for v in list(values)[:SAMPLE]:
        if pd.isna(v):
            out.append(None)
        elif hasattr(v, "item"):
            out.append(v.item())
        else:
            out.append(v)
    return out


def check(df):
    """Run every check on ``df`` and return a JSON-friendly report dict."""
    failures, warnings = [], []
    n = int(len(df))

    report: dict[str, Any] = {
        "rows": n,
        "columns": [str(c) for c in df.columns],
        "missing_columns": [c for c in EXPECTED_COLS if c not in df.columns],
        "null_counts": {str(c): int(v) for c, v in df.isna().sum().items()},
    }

    missing_required = [c for c in REQUIRED_COLS if c not in df.columns]
    if missing_required:
        failures.append(f"missing required columns: {', '.join(missing_required)}")
    if report["missing_columns"] and not missing_required:
        warnings.append(f"missing expected columns: {', '.join(report['missing_columns'])}")

    # ---- hard rules (same as the original DAG validate) ----
    if n < MIN_ROWS:
        failures.append(f"only {n} rows , need at least {MIN_ROWS}")

    if "slug" in df.columns:
        dup_slug = df.loc[df["slug"].duplicated(keep=False), "slug"].drop_duplicates()
        report["duplicate_slugs"] = _sample(dup_slug)
        report["duplicate_slug_count"] = int(df["slug"].duplicated().sum())
        if report["duplicate_slug_count"]:
            failures.append(
                f"duplicate slugs ({report['duplicate_slug_count']}): {report['duplicate_slugs']}"
            )

    rank = _num(df, "rank")
    if "rank" in df.columns:
        dup_rank = df.loc[df["rank"].duplicated(keep=False), "rank"].drop_duplicates()
        report["duplicate_ranks"] = _sample(dup_rank)
        report["duplicate_rank_count"] = int(df["rank"].duplicated().sum())
        if report["duplicate_rank_count"]:
            failures.append(
                f"duplicate ranks ({report['duplicate_rank_count']}): {report['duplicate_ranks']}"
            )

    price = _num(df, "price")
    if "price" in df.columns:
        report["non_positive_price_count"] = int((price <= 0).sum())
        if report["non_positive_price_count"]:
            failures.append(f"non-positive prices ({report['non_positive_price_count']} rows)")

    # ---- soft rules ----
    if "price" in df.columns:
        report["null_price_count"] = int(price.isna().sum())
        if report["null_price_count"]:
            warnings.append(f"{report['null_price_count']} rows with missing price")

    for col in ("name", "symbol"):
        if col in df.columns and report["null_counts"].get(col, 0):
            warnings.append(f"{report['null_counts'][col]} rows with missing {col}")

    for col in ("volume_24h", "market_cap", "fdv"):
        if col not in df.columns:
            continue
        values = _num(df, col)
        neg = int((values < 0).sum())
        report[f"negative_{col}_count"] = neg
        if neg:
            warnings.append(f"{neg} rows with negative {col}")

    if "volume_24h" in df.columns and n:
        zero_vol = int((_num(df, "volume_24h") == 0).sum())
        report["zero_volume_count"] = zero_vol
        if zero_vol / n > MAX_ZERO_VOLUME_SHARE:
            warnings.append(f"{zero_vol}/{n} rows have zero 24h volume")

    if "market_cap" in df.columns:
        mcap = _num(df, "market_cap")
        share = float(mcap.notna().mean()) if n else 0.0
        report["market_cap_share"] = round(share, 4)
        if n and share < MIN_MARKET_CAP_SHARE:
            warnings.append(
                f"only {share:.1%} of rows have market_cap (expected >= {MIN_MARKET_CAP_SHARE:.0%})"
            )
        if "fdv" in df.columns:
            fdv = _num(df, "fdv")
            above = int((mcap > fdv * 1.01).sum())
            report["market_cap_above_fdv_count"] = above
            if above:
                warnings.append(f"{above} rows where market_cap > fdv")

    if "rank" in df.columns:
        valid = rank.dropna()
        if len(valid):
            rmin, rmax = int(valid.min()), int(valid.max())
            gaps = sorted(set(range(rmin, rmax + 1)) - set(valid.astype(int)))
            report.update(
                rank_min=rmin, rank_max=rmax, rank_gaps=gaps[:SAMPLE], rank_gap_count=len(gaps)
            )
            if rmin != 1:
                warnings.append(f"ranks start at {rmin}, expected 1")
            if gaps:
                warnings.append(
                    f"{len(gaps)} missing ranks between {rmin} and {rmax}: {gaps[:SAMPLE]}"
                )
            if (valid <= 0).any():
                warnings.append(f"{int((valid <= 0).sum())} rows with rank <= 0")
        null_rank = int(rank.isna().sum())
        if null_rank:
            warnings.append(f"{null_rank} rows with missing rank")

    if "change_24h" in df.columns:
        ch = _num(df, "change_24h")
        extreme = df.loc[ch.abs() > EXTREME_CHANGE_24H]
        report["extreme_change_24h_count"] = int(len(extreme))
        if len(extreme):
            label = extreme["slug"] if "slug" in extreme.columns else extreme.index
            warnings.append(
                f"{len(extreme)} rows with |change_24h| > {EXTREME_CHANGE_24H:g}%: {_sample(label)}"
            )

    if "snapshot_date" in df.columns:
        dates = sorted(str(d) for d in df["snapshot_date"].dropna().unique())
        report["snapshot_dates"] = dates
        if len(dates) > 1:
            warnings.append(f"file contains {len(dates)} snapshot dates: {dates}")

    report["failures"] = failures
    report["warnings"] = warnings
    report["ok"] = not failures
    return report


def format_report(report, source=None):
    lines = [f"data quality report{f' for {source}' if source else ''}:"]
    lines.append(f"  rows: {report['rows']}")
    if "rank_min" in report:
        lines.append(
            f"  ranks: {report['rank_min']}..{report['rank_max']} ({report['rank_gap_count']} gaps)"
        )
    if "market_cap_share" in report:
        lines.append(f"  rows with market_cap: {report['market_cap_share']:.1%}")
    nulls = {k: v for k, v in report["null_counts"].items() if v}
    lines.append(f"  null counts: {nulls if nulls else 'none'}")
    lines.append(
        "  duplicates: slug={} rank={}".format(
            report.get("duplicate_slug_count", "n/a"), report.get("duplicate_rank_count", "n/a")
        )
    )
    lines.append(f"  non-positive prices: {report.get('non_positive_price_count', 'n/a')}")
    lines.append(f"  hard failures: {len(report['failures'])}, warnings: {len(report['warnings'])}")
    for f in report["failures"]:
        lines.append(f"  FAIL: {f}")
    for w in report["warnings"]:
        lines.append(f"  WARN: {w}")
    lines.append(f"  result: {'PASSED' if report['ok'] else 'FAILED'}")
    return "\n".join(lines)


def to_results(report):
    """Flatten a :func:`check` report into rows for ``quality_results``."""
    results = [
        {
            "check_name": "hard_rules",
            "passed": report["ok"],
            "severity": "error",
            "details": {"rows": report["rows"], "failures": report["failures"]},
        }
    ]
    results += [
        {"check_name": f"warning_{i}", "passed": False, "severity": "warning", "details": w}
        for i, w in enumerate(report["warnings"], 1)
    ]
    results.append(
        {
            "check_name": "null_counts",
            "passed": True,
            "severity": "info",
            "details": {k: v for k, v in report["null_counts"].items() if v},
        }
    )
    return results


def validate(clean_path):
    """Check the clean CSV at ``clean_path``; raise ValueError on hard failures."""
    df = pd.read_csv(clean_path)
    report = check(df)
    log.info("%s", format_report(report, clean_path))
    for w in report["warnings"]:
        log.warning("quality warning: %s", w)
    if report["failures"]:
        raise ValueError("data quality check failed : " + "; ".join(report["failures"]))
    log.info(
        "data quality is ok: %d rows (%d warnings) in %s",
        report["rows"],
        len(report["warnings"]),
        clean_path,
    )
    return clean_path


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    validate(sys.argv[1])
