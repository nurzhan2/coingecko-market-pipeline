"""Analytics layer: charts + summary over the CoinGecko SQLite database.

Usage:
    python -m src.analytics [--db data/output.db] [--out docs/charts]

Reads coins + market_snapshots, works on the latest snapshot_date and, when the
database holds two or more dates, adds day-over-day charts and a summary
section. Writes presentation-ready PNGs (16:9, 200 dpi) and summary.md.

Units: price / volume / market cap / FDV are USD; change_* columns are already
percentages (4.17 == +4.17 %).
"""

import argparse
import logging
import math
import re
import sqlite3
import sys
from datetime import UTC, datetime
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from matplotlib.patches import Patch  # noqa: E402
from matplotlib.ticker import FixedLocator, FuncFormatter, MaxNLocator, NullLocator  # noqa: E402

log = logging.getLogger(__name__)

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DB = ROOT / "data" / "output.db"
DEFAULT_OUT = ROOT / "docs" / "charts"

# --- visual system (validated default palette, light mode) -------------------
SURFACE = "#ffffff"
INK = "#191919"  # primary text
INK2 = "#666666"  # secondary text: ticks, subtitles, legend
GRID = "#e7e7e7"  # hairline gridlines
AXIS = "#c2c2c2"  # baseline / axis
BLUE = "#257de0"  # categorical slot 1 / diverging positive pole
ORANGE = "#f47230"  # categorical slot 2
AQUA = "#00b894"  # categorical slot 3
RED = "#ec4647"  # diverging negative pole
NEUTRAL = "#c9c9c9"  # "the rest" - de-emphasised fill

FIGSIZE = (13.33, 7.5)  # 16:9 slide
DPI = 200
MAX_LABEL = 30

# Same heuristic as Q5 in sql/queries.sql.
STABLE_PRICE = (0.98, 1.02)
STABLE_MAX_24H = 0.5
STABLE_MAX_7D = 1.0


# ----------------------------------------------------------------------------- helpers
def fmt_usd(v, digits=None):
    """$1.22T / $206B / $5.3B / $72M / $1,234."""
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return "n/a"
    a = abs(v)
    for scale, suffix in ((1e12, "T"), (1e9, "B"), (1e6, "M"), (1e3, "K")):
        if a >= scale:
            x = v / scale
            d = digits if digits is not None else (2 if abs(x) < 10 else 1 if abs(x) < 100 else 0)
            return f"${x:,.{d}f}{suffix}"
    return f"${v:,.2f}"


def fmt_price(v):
    if v >= 1000:
        return f"${v:,.0f}"
    if v >= 1:
        return f"${v:,.2f}"
    if v >= 0.01:
        return f"${v:.4f}"
    return f"${v:.3g}"


def fmt_pct(v, digits=2):
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return "n/a"
    return f"{v:+.{digits}f}%".replace("-", "−")


def coin_label(row, limit=MAX_LABEL):
    name = str(row["name"])
    sym = str(row["symbol"])
    if len(name) + len(sym) + 3 > limit:
        name = (
            re.sub(r"\s*\(.*?\)", "", name).strip() or name
        )  # drop "(bStocks Tokenized ETF)" etc.
    if len(name) + len(sym) + 3 > limit:
        name = name[: max(4, limit - len(sym) - 4)].rstrip() + "…"
    return f"{name} ({sym})"


def is_stablecoin(df):
    return (
        df["price"].between(*STABLE_PRICE)
        & (df["change_24h"].abs() < STABLE_MAX_24H)
        & (df["change_7d"].fillna(0).abs() < STABLE_MAX_7D)
    )


def setup_style():
    plt.rcParams.update(
        {
            "font.family": "sans-serif",
            "font.sans-serif": ["Liberation Sans", "Arial", "DejaVu Sans"],
            "font.size": 13,
            "text.color": INK,
            "text.parse_math": False,  # "$" in labels is a currency sign, not TeX
            "axes.edgecolor": AXIS,
            "axes.labelcolor": INK2,
            "axes.labelsize": 14,
            "axes.linewidth": 1,
            "axes.facecolor": SURFACE,
            "figure.facecolor": SURFACE,
            "xtick.color": INK2,
            "ytick.color": INK2,
            "xtick.labelsize": 13,
            "ytick.labelsize": 13,
            "xtick.major.size": 0,
            "ytick.major.size": 0,
            "xtick.minor.size": 0,
            "ytick.minor.size": 0,
            "xtick.major.pad": 6,
            "ytick.major.pad": 8,
            "legend.frameon": False,
            "legend.fontsize": 13,
            "savefig.facecolor": SURFACE,
        }
    )


def new_figure(title, subtitle, footer, figsize=FIGSIZE):
    fig = plt.figure(figsize=figsize)
    fig.text(0.04, 0.955, title, fontsize=22, fontweight="bold", color=INK, va="top")
    fig.text(0.04, 0.895, subtitle, fontsize=14, color=INK2, va="top")
    fig.text(0.04, 0.025, footer, fontsize=11, color=INK2, va="bottom")
    return fig


def style_axes(ax, grid="x"):
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    if grid in {"x", "y"}:
        ax.spines["left"].set_visible(False)
    ax.set_axisbelow(True)
    if grid in ("x", "both"):
        ax.xaxis.grid(True, color=GRID, linewidth=1, linestyle="-")
    if grid in ("y", "both"):
        ax.yaxis.grid(True, color=GRID, linewidth=1, linestyle="-")


def usd_axis_formatter():
    def f(v, _):
        if v <= 0:
            return ""
        return fmt_usd(v, digits=0) if v >= 1000 else f"${v:,.0f}" if v >= 1 else f"${v:g}"

    return FuncFormatter(f)


def decade_ticks(lo, hi):
    return [10.0**k for k in range(math.floor(math.log10(lo)), math.ceil(math.log10(hi)) + 1)]


def save(fig, out_dir, name):
    path = out_dir / name
    fig.savefig(path, dpi=DPI)
    plt.close(fig)
    log.info("saved chart %s", path)
    return path


# ----------------------------------------------------------------------------- data
def load_snapshots(db_path):
    if not Path(db_path).exists():
        raise FileNotFoundError(f"database not found: {db_path}")
    with sqlite3.connect(db_path) as conn:
        df = pd.read_sql_query(
            "SELECT s.*, c.slug, c.name, c.symbol "
            "FROM market_snapshots s JOIN coins c ON c.id = s.coin_id "
            "ORDER BY s.snapshot_date, s.rank",
            conn,
        )
    log.info(
        "loaded %d snapshot rows for %d dates from %s",
        len(df),
        df["snapshot_date"].nunique(),
        db_path,
    )
    return df


# ----------------------------------------------------------------------------- charts
def chart_top_market_cap(latest, ctx, out_dir, n=15):
    top = latest.dropna(subset=["market_cap"]).nlargest(n, "market_cap").iloc[::-1]
    base = 10.0 ** math.floor(math.log10(top["market_cap"].min() / 2))
    fig = new_figure(
        f"Top {len(top)} cryptocurrencies by market capitalisation",
        f"Snapshot {ctx['date']}  ·  log scale: each gridline is 10× the previous",
        ctx["footer"],
    )
    ax = fig.add_axes([0.25, 0.12, 0.70, 0.72])
    style_axes(ax, "x")
    y = np.arange(len(top))
    ax.barh(y, top["market_cap"] - base, left=base, height=0.62, color=BLUE)
    ax.set_xscale("log")
    ax.set_xlim(base, top["market_cap"].max() * 8)
    ax.xaxis.set_major_locator(FixedLocator(decade_ticks(base, top["market_cap"].max())))
    ax.xaxis.set_minor_locator(NullLocator())
    ax.xaxis.set_major_formatter(usd_axis_formatter())
    ax.set_yticks(y, [coin_label(r) for _, r in top.iterrows()], color=INK)
    ax.set_ylim(-0.6, len(top) - 0.4)
    for yi, v in zip(y, top["market_cap"], strict=False):
        ax.text(v * 1.12, yi, fmt_usd(v), va="center", ha="left", fontsize=12, color=INK)
    ax.set_xlabel("Market capitalisation, USD (log scale)")
    return save(fig, out_dir, "01_top15_market_cap.png")


def chart_change_histogram(latest, ctx, out_dir, cap=25):
    ch = latest["change_24h"].dropna()
    lo = max(math.floor(ch.min()), -cap)
    hi = min(math.ceil(ch.max()), cap)
    lo, hi = min(lo, -1), max(hi, 1)
    under = ch[ch < lo]
    over = ch[ch > hi]
    inside = ch[(ch >= lo) & (ch <= hi)]
    edges = np.arange(lo, hi + 1, 1.0)
    counts, edges = np.histogram(inside, bins=edges)
    med = float(ch.median())

    fig = new_figure(
        "Distribution of 24-hour price changes",
        f"{len(ch)} coins, snapshot {ctx['date']}  ·  1-percentage-point bins  ·  "
        f"{int((ch > 0).sum())} up, {int((ch < 0).sum())} down, {int((ch == 0).sum())} flat",
        ctx["footer"],
    )
    ax = fig.add_axes([0.08, 0.14, 0.88, 0.68])
    style_axes(ax, "y")
    colors = [BLUE if left >= 0 else RED for left in edges[:-1]]
    ax.bar(
        edges[:-1], counts, width=1.0, align="edge", color=colors, edgecolor=SURFACE, linewidth=1.5
    )
    xmin, xmax = lo, hi
    step = 5 if hi - lo <= 60 else 10
    tick_pos = [float(t) for t in range(math.ceil(lo / step) * step, hi + 1, step)]
    tick_lab = [fmt_pct(t, 0) if t else "0%" for t in tick_pos]
    # Tail bins sit one empty bin away from the main range (the gap marks the break).
    if len(over):
        ax.bar(
            hi + 2,
            len(over),
            width=1.0,
            align="edge",
            color=BLUE,
            edgecolor=SURFACE,
            linewidth=1.5,
            hatch="///",
        )
        ax.text(
            hi + 3,
            len(over) + counts.max() * 0.03,
            f"{len(over)} coin{'s' if len(over) > 1 else ''} above {fmt_pct(hi, 0)}\n"
            f"(max {fmt_pct(over.max(), 0)})",
            ha="right",
            va="bottom",
            fontsize=12,
            color=INK2,
        )
        xmax = hi + 3
        keep = [i for i, t in enumerate(tick_pos) if t < hi + 2.5 - step * 0.7]
        tick_pos = [tick_pos[i] for i in keep] + [hi + 2.5]
        tick_lab = [tick_lab[i] for i in keep] + [f">{fmt_pct(hi, 0)}"]
    if len(under):
        ax.bar(
            lo - 3,
            len(under),
            width=1.0,
            align="edge",
            color=RED,
            edgecolor=SURFACE,
            linewidth=1.5,
            hatch="///",
        )
        ax.text(
            lo - 3,
            len(under) + counts.max() * 0.03,
            f"{len(under)} coin{'s' if len(under) > 1 else ''} below {fmt_pct(lo, 0)}\n"
            f"(min {fmt_pct(under.min(), 0)})",
            ha="left",
            va="bottom",
            fontsize=12,
            color=INK2,
        )
        xmin = lo - 3
        keep = [i for i, t in enumerate(tick_pos) if t > lo - 2.5 + step * 0.7]
        tick_pos = [lo - 2.5] + [tick_pos[i] for i in keep]
        tick_lab = [f"<{fmt_pct(lo, 0)}"] + [tick_lab[i] for i in keep]
    ax.set_xlim(xmin - 0.5, xmax + 0.5)
    ax.set_xticks(tick_pos, tick_lab)
    ax.set_ylim(0, counts.max() * 1.18)
    ax.axvline(0, color=AXIS, linewidth=1)
    ax.axvline(med, color=INK, linewidth=1.5)
    ax.text(
        med + 0.3,
        counts.max() * 1.12,
        f"Median {fmt_pct(med)}",
        ha="left",
        va="top",
        fontsize=13,
        color=INK,
        fontweight="bold",
    )
    ax.set_xlabel("24-hour price change")
    ax.set_ylabel("Number of coins")
    ax.legend(
        handles=[
            Patch(color=BLUE, label="Up or flat (≥ 0%)"),
            Patch(color=RED, label="Down (< 0%)"),
        ],
        loc="upper right",
        ncol=2,
        bbox_to_anchor=(1.0, 1.08),
    )
    return save(fig, out_dir, "02_change_24h_distribution.png")


def chart_gainers_losers(latest, ctx, out_dir, n=10):
    d = latest.dropna(subset=["change_24h"])
    gain = d.nlargest(n, "change_24h")
    gain = gain[gain["change_24h"] > 0]
    loss = d.nsmallest(n, "change_24h")
    loss = loss[loss["change_24h"] < 0]
    rows = pd.concat([gain, loss.iloc[::-1]]).iloc[::-1].reset_index(drop=True)

    mags = rows["change_24h"].abs().sort_values(ascending=False).to_numpy()
    # A single extreme outlier would flatten every other bar: cut the axis and say so.
    cut = len(mags) > 1 and mags[0] > 2.5 * mags[1]
    lim = mags[1] * 1.15 if cut else mags[0] * 1.02
    # Same scale on both sides of zero, but each side only as wide as it needs:
    # its bars + value labels, or the coin names from the other side, whichever is wider.
    g = min(gain["change_24h"].max(), lim) * 1.2 if len(gain) else 0
    l_ = min(-loss["change_24h"].min(), lim) * 1.35 if len(loss) else 0
    right = max(g, 0.5 * l_, 1)
    left = max(l_, 0.5 * g, 1)

    subtitle = f"Top {len(gain)} gainers and top {len(loss)} losers by 24-hour change, snapshot {ctx['date']}"
    if cut:
        subtitle += "  ·  axis cut: hatched bar exceeds the scale"
    fig = new_figure("Biggest 24-hour movers: gainers vs losers", subtitle, ctx["footer"])
    ax = fig.add_axes([0.04, 0.12, 0.92, 0.72])
    style_axes(ax, "x")
    ax.spines["bottom"].set_visible(False)
    y = np.arange(len(rows))
    vals = rows["change_24h"].to_numpy()
    shown = np.clip(vals, -lim, lim)
    colors = [BLUE if v > 0 else RED for v in vals]
    bars = ax.barh(y, shown, height=0.66, color=colors)
    for b, v in zip(bars, vals, strict=False):
        if abs(v) > lim:
            b.set_hatch("///")
            b.set_edgecolor(SURFACE)
    ax.axvline(0, color=AXIS, linewidth=1)
    for yi, v, s, (_, r) in zip(y, vals, shown, rows.iterrows(), strict=False):
        pos = v > 0
        ax.annotate(
            coin_label(r),
            (0, yi),
            xytext=(-8 if pos else 8, 0),
            textcoords="offset points",
            ha="right" if pos else "left",
            va="center",
            fontsize=12,
            color=INK,
        )
        ax.annotate(
            fmt_pct(v, 1),
            (s, yi),
            xytext=(6 if pos else -6, 0),
            textcoords="offset points",
            ha="left" if pos else "right",
            va="center",
            fontsize=12,
            color=INK,
            fontweight="bold" if abs(v) > lim else "normal",
        )
    ax.set_xlim(-left, right)
    ax.set_ylim(-0.6, len(rows) - 0.4)
    ax.set_yticks([])
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: fmt_pct(v, 0) if v else "0%"))
    ax.set_xlabel("24-hour price change")
    ax.legend(
        handles=[Patch(color=BLUE, label="Gainers"), Patch(color=RED, label="Losers")],
        loc="lower right",
        ncol=2,
    )
    return save(fig, out_dir, "03_gainers_vs_losers_24h.png")


def chart_concentration(latest, ctx, out_dir):
    caps = latest["market_cap"].dropna().sort_values(ascending=False).to_numpy()
    names = latest.dropna(subset=["market_cap"]).sort_values("market_cap", ascending=False)
    total = caps.sum()
    share = caps / total * 100
    n = len(caps)
    k10 = min(10, n)
    top10 = share[:k10].sum()

    segs = (
        [
            (coin_label(names.iloc[0], 40), share[0], BLUE, SURFACE),
            (coin_label(names.iloc[1], 40), share[1], ORANGE, SURFACE),
            (f"Ranks 3–{k10} ({k10 - 2} coins)", share[2:k10].sum(), AQUA, SURFACE),
            (f"Ranks {k10 + 1}–{n} ({n - k10} coins)", share[k10:].sum(), NEUTRAL, INK),
        ]
        if n > 10
        else [
            (coin_label(r, 40), s, BLUE, SURFACE)
            for (_, r), s in zip(names.iterrows(), share, strict=False)
        ]
    )

    fig = new_figure(
        f"Market-cap concentration: top 10 vs the other {n - k10} coins",
        f"Share of total market cap ({fmt_usd(total)} across {n} coins), snapshot {ctx['date']}",
        ctx["footer"],
    )
    # Panel A: one whole split into parts.
    ax1 = fig.add_axes([0.04, 0.68, 0.92, 0.12])
    left = 0.0
    for _label, s, color, txt in segs:
        ax1.barh(0, s, left=left, height=0.8, color=color, edgecolor=SURFACE, linewidth=2)
        if s >= 4:
            ax1.text(
                left + 0.8,
                0,
                f"{s:.1f}%",
                ha="left",
                va="center",
                fontsize=15,
                fontweight="bold",
                color=txt,
            )
        left += s
    ax1.set_xlim(0, 100)
    ax1.set_ylim(-0.5, 0.95)
    ax1.axis("off")
    # bracket over the top 10
    ax1.plot([0, 0, top10, top10], [0.55, 0.7, 0.7, 0.55], color=INK, linewidth=1.2, clip_on=False)
    ax1.text(
        top10 / 2,
        0.75,
        f"Top 10 = {top10:.1f}% of all market cap",
        ha="center",
        va="bottom",
        fontsize=14,
        fontweight="bold",
        color=INK,
    )
    ax1.legend(
        handles=[
            Patch(color=c, label=f"{lab}" + ("" if s >= 4 else f"  {s:.1f}%"))
            for lab, s, c, _ in segs
        ],
        loc="upper left",
        bbox_to_anchor=(0, -0.05),
        ncol=len(segs),
        fontsize=12,
        handlelength=1.2,
        columnspacing=1.6,
    )

    # Panel B: cumulative share curve (Lorenz-style).
    ax2 = fig.add_axes([0.08, 0.13, 0.86, 0.43])
    style_axes(ax2, "y")
    x = np.arange(1, n + 1)
    cum = np.cumsum(share)
    ax2.plot(x, cum, color=BLUE, linewidth=2.5, solid_capstyle="round")
    ax2.set_xscale("log")
    ax2.set_xlim(0.8, n * 1.3)
    ax2.set_ylim(0, 105)
    ticks = [t for t in (1, 2, 5, 10, 20, 50, 100, 200, 300, 500) if t <= n]
    ax2.xaxis.set_major_locator(FixedLocator(ticks))
    ax2.xaxis.set_minor_locator(NullLocator())
    ax2.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{int(v)}"))
    ax2.yaxis.set_major_locator(FixedLocator([0, 25, 50, 75, 100]))
    ax2.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{int(v)}%"))
    for k in [m for m in (1, 10, 50) if m <= n]:
        ax2.plot(
            k, cum[k - 1], "o", markersize=9, color=BLUE, markeredgecolor=SURFACE, markeredgewidth=2
        )
        ax2.annotate(
            f"Top {k}: {cum[k - 1]:.1f}%",
            (k, cum[k - 1]),
            xytext=(8, -16),
            textcoords="offset points",
            fontsize=12,
            color=INK,
        )
    ax2.set_xlabel("Number of largest coins included (log scale)")
    ax2.set_ylabel("Cumulative share")
    return save(fig, out_dir, "04_market_cap_concentration.png")


def chart_volume_vs_mcap(latest, ctx, out_dir):
    d = latest.dropna(subset=["volume_24h", "market_cap"])
    zero = int((d["volume_24h"] <= 0).sum())
    d = d[(d["volume_24h"] > 0) & (d["market_cap"] > 0)].copy()
    d["stable"] = is_stablecoin(d)
    d["turnover"] = d["volume_24h"] / d["market_cap"]

    sub = f"{len(d)} coins, snapshot {ctx['date']}  ·  both axes log scale  ·  diagonals = daily turnover (volume ÷ market cap)"
    if zero:
        sub += f"  ·  {zero} zero-volume coins omitted"
    fig = new_figure("24-hour trading volume vs market capitalisation", sub, ctx["footer"])
    ax = fig.add_axes([0.09, 0.13, 0.86, 0.70])
    style_axes(ax, "both")
    ax.spines["left"].set_visible(True)
    ax.set_xscale("log")
    ax.set_yscale("log")
    xlo, xhi = d["market_cap"].min() / 1.6, d["market_cap"].max() * 2.5
    ylo, yhi = d["volume_24h"].min() / 3, d["volume_24h"].max() * 3
    ax.set_xlim(xlo, xhi)
    ax.set_ylim(ylo, yhi)
    # Reference diagonals (volume = t x market cap). Each label sits on its line at
    # the spot farthest (in log space) from any data point, rotated to the line.
    picks = pd.concat([d.nlargest(3, "market_cap"), d.nlargest(1, "turnover")]).drop_duplicates(
        "coin_id"
    )
    lx, ly = np.log10(d["market_cap"].to_numpy()), np.log10(d["volume_24h"].to_numpy())
    # also keep clear of the symbol labels drawn to the right of the picked points
    px, py = np.log10(picks["market_cap"].to_numpy()), np.log10(picks["volume_24h"].to_numpy())
    lx = np.concatenate([lx, px + 0.25, px + 0.5])
    ly = np.concatenate([ly, py + 0.1, py + 0.1])
    p0 = ax.transData.transform((xlo, xlo))
    p1 = ax.transData.transform((xlo * 10, xlo * 10))
    angle = math.degrees(math.atan2(p1[1] - p0[1], p1[0] - p0[0]))
    for t, lab in (
        (1.0, "100% of market cap traded per day"),
        (0.1, "10%"),
        (0.01, "1%"),
        (0.001, "0.1%"),
    ):
        xs = np.array([xlo, xhi])
        ax.plot(xs, xs * t, color=AXIS, linewidth=1, zorder=1)
        cands = np.linspace(math.log10(xlo) + 0.4, math.log10(xhi) - 0.6, 60)
        cands = cands[
            (cands + math.log10(t) > math.log10(ylo) + 0.3)
            & (cands + math.log10(t) < math.log10(yhi) - 0.7)
        ]
        if not len(cands):
            continue
        clear = [np.min(np.hypot(lx - c, ly - (c + math.log10(t)))) for c in cands]
        c = cands[int(np.argmax(clear))]
        ax.text(
            10**c,
            10**c * t,
            lab,
            fontsize=11,
            color=INK2,
            ha="center",
            va="bottom",
            rotation=angle,
            rotation_mode="anchor",
            zorder=2,
        )
    other, stab = d[~d["stable"]], d[d["stable"]]
    ax.scatter(
        other["market_cap"],
        other["volume_24h"],
        s=55,
        color=BLUE,
        alpha=0.85,
        edgecolor=SURFACE,
        linewidth=1,
        label=f"Other coins ({len(other)})",
        zorder=3,
    )
    ax.scatter(
        stab["market_cap"],
        stab["volume_24h"],
        s=55,
        color=ORANGE,
        alpha=0.95,
        edgecolor=SURFACE,
        linewidth=1,
        label=f"Likely stablecoins ({len(stab)})",
        zorder=3,
    )
    # label a few notable points: the 3 largest + the highest-turnover coin
    for _, r in picks.iterrows():
        ax.annotate(
            f"{r['symbol']}",
            (r["market_cap"], r["volume_24h"]),
            xytext=(8, 4),
            textcoords="offset points",
            fontsize=12,
            color=INK,
            fontweight="bold",
            zorder=4,
        )
    ticks_x = [t for t in decade_ticks(xlo, xhi) if xlo <= t <= xhi]
    ticks_y = [t for t in decade_ticks(ylo, yhi) if ylo <= t <= yhi]
    ax.xaxis.set_major_locator(FixedLocator(ticks_x))
    ax.yaxis.set_major_locator(FixedLocator(ticks_y))
    ax.xaxis.set_minor_locator(NullLocator())
    ax.yaxis.set_minor_locator(NullLocator())
    ax.xaxis.set_major_formatter(usd_axis_formatter())
    ax.yaxis.set_major_formatter(usd_axis_formatter())
    ax.set_xlabel("Market capitalisation, USD (log scale)")
    ax.set_ylabel("24-hour volume, USD (log scale)")
    ax.legend(loc="lower right", markerscale=1.2)
    return save(fig, out_dir, "05_volume_vs_market_cap.png")


def chart_fdv_dilution(latest, ctx, out_dir, n=20):
    top = latest.dropna(subset=["market_cap", "fdv"]).nlargest(n, "market_cap").copy()
    top["ratio"] = top["fdv"] / top["market_cap"]
    top = top.iloc[::-1]
    fig = new_figure(
        f"Fully diluted valuation vs market cap, top {len(top)} coins",
        f"FDV ÷ market cap, snapshot {ctx['date']}  ·  1.0× = whole max supply already "
        "circulating; higher = more tokens still to unlock",
        ctx["footer"],
    )
    ax = fig.add_axes([0.25, 0.12, 0.70, 0.72])
    style_axes(ax, "x")
    y = np.arange(len(top))
    ax.barh(y, top["ratio"] - 1, left=1, height=0.62, color=BLUE)
    ax.axvline(1, color=AXIS, linewidth=1.2)
    rmax = max(top["ratio"].max(), 1.5)
    ax.set_xlim(min(0.95, top["ratio"].min() - 0.05), rmax * 1.12)
    for yi, r in zip(y, top["ratio"], strict=False):
        ax.text(
            max(r, 1) + rmax * 0.01,
            yi,
            f"{r:.2f}×",
            va="center",
            ha="left",
            fontsize=12,
            color=INK,
            fontweight="bold" if r >= 1.5 else "normal",
        )
    ax.set_yticks(y, [coin_label(r) for _, r in top.iterrows()], color=INK)
    ax.set_ylim(-0.6, len(top) - 0.4)
    step = 0.5 if rmax <= 3 else 1.0
    ax.xaxis.set_major_locator(FixedLocator(np.arange(1, rmax * 1.12, step).tolist()))
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}×"))
    ax.set_xlabel("Fully diluted valuation ÷ market cap")
    return save(fig, out_dir, "06_fdv_dilution_top20.png")


# --- day-over-day (only when >= 2 snapshot dates) ----------------------------
def rank_moves(df, prev_date, cur_date):
    prev = df[df["snapshot_date"] == prev_date][["coin_id", "rank", "market_cap"]]
    cur = df[df["snapshot_date"] == cur_date][["coin_id", "name", "symbol", "rank", "market_cap"]]
    m = cur.merge(prev, on="coin_id", suffixes=("", "_prev"))
    m["gained"] = m["rank_prev"] - m["rank"]
    m["mcap_change_pct"] = (m["market_cap"] / m["market_cap_prev"] - 1) * 100
    entered = len(set(cur["coin_id"]) - set(prev["coin_id"]))
    left = len(set(prev["coin_id"]) - set(cur["coin_id"]))
    return m, entered, left


def chart_rank_movers(moves, ctx, out_dir, prev_date, n=10):
    up = moves[moves["gained"] > 0].nlargest(n, "gained")
    down = moves[moves["gained"] < 0].nsmallest(n, "gained")
    rows = pd.concat([up, down.iloc[::-1]]).iloc[::-1].reset_index(drop=True)
    if rows.empty:
        log.info("no rank changes between %s and %s - skipping rank chart", prev_date, ctx["date"])
        return None
    fig = new_figure(
        "Biggest rank changes since the previous snapshot",
        f"Positions gained or lost in the market-cap ranking, {prev_date} → {ctx['date']}",
        ctx["footer"],
    )
    ax = fig.add_axes([0.04, 0.12, 0.92, 0.72])
    style_axes(ax, "x")
    ax.spines["bottom"].set_visible(False)
    y = np.arange(len(rows))
    vals = rows["gained"].to_numpy()
    ax.barh(y, vals, height=0.66, color=[BLUE if v > 0 else RED for v in vals])
    ax.axvline(0, color=AXIS, linewidth=1)
    lim = max(abs(vals).max(), 1) * 1.45
    for yi, v, (_, r) in zip(y, vals, rows.iterrows(), strict=False):
        pos = v > 0
        ax.annotate(
            f"{coin_label(r)}  #{int(r['rank_prev'])}→#{int(r['rank'])}",
            (0, yi),
            xytext=(-8 if pos else 8, 0),
            textcoords="offset points",
            ha="right" if pos else "left",
            va="center",
            fontsize=12,
            color=INK,
        )
        ax.annotate(
            f"{int(v):+d}".replace("-", "−"),
            (v, yi),
            xytext=(6 if pos else -6, 0),
            textcoords="offset points",
            ha="left" if pos else "right",
            va="center",
            fontsize=12,
            color=INK,
        )
    ax.set_xlim(-lim, lim)
    ax.set_ylim(-0.6, len(rows) - 0.4)
    ax.set_yticks([])
    ax.xaxis.set_major_formatter(
        FuncFormatter(lambda v, _: f"{int(v):+d}".replace("-", "−") if v else "0")
    )
    ax.set_xlabel("Rank positions gained (+) or lost (−)")
    ax.legend(
        handles=[Patch(color=BLUE, label="Climbed"), Patch(color=RED, label="Fell")],
        loc="lower right",
        ncol=2,
    )
    return save(fig, out_dir, "07_rank_movers.png")


def chart_total_mcap_trend(daily, ctx, out_dir):
    fig = new_figure(
        "Total market capitalisation per snapshot",
        f"Sum of market cap across tracked coins, {daily['snapshot_date'].iloc[0]} → "
        f"{daily['snapshot_date'].iloc[-1]} ({len(daily)} snapshots)  ·  y-axis does not start at zero",
        ctx["footer"],
    )
    ax = fig.add_axes([0.09, 0.14, 0.85, 0.68])
    style_axes(ax, "y")
    x = pd.to_datetime(daily["snapshot_date"])
    ax.plot(
        x,
        daily["total_mcap"],
        color=BLUE,
        linewidth=2.5,
        marker="o",
        markersize=9,
        markeredgecolor=SURFACE,
        markeredgewidth=2,
    )
    lo, hi = daily["total_mcap"].min(), daily["total_mcap"].max()
    pad = max((hi - lo) * 0.25, hi * 0.02)
    ax.set_ylim(lo - pad, hi + pad)
    ax.yaxis.set_major_locator(MaxNLocator(nbins=6, steps=[1, 2, 5, 10]))
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: fmt_usd(v)))
    last = daily.iloc[-1]
    ax.annotate(
        fmt_usd(last["total_mcap"]),
        (x.iloc[-1], last["total_mcap"]),
        xytext=(10, 8),
        textcoords="offset points",
        fontsize=13,
        fontweight="bold",
        color=INK,
    )
    ax.set_xticks(x, [d.strftime("%b %d") for d in x] if len(x) <= 15 else None)
    ax.set_xlabel("Snapshot date")
    ax.set_ylabel("Total market cap, USD")
    return save(fig, out_dir, "08_total_market_cap_trend.png")


# ----------------------------------------------------------------------------- summary
def compute_summary(latest):
    d = latest
    total = d["market_cap"].sum()
    caps = d["market_cap"].dropna().sort_values(ascending=False)
    ch = d["change_24h"].dropna()
    by_ch = d.dropna(subset=["change_24h"])
    g = by_ch.loc[by_ch["change_24h"].idxmax()]
    l_ = by_ch.loc[by_ch["change_24h"].idxmin()]
    stable = d[is_stablecoin(d)]
    btc = d.nlargest(1, "market_cap").iloc[0]
    return {
        "coins": len(d),
        "total_mcap": total,
        "total_volume": d["volume_24h"].sum(),
        "top10_share": caps.head(10).sum() / total * 100,
        "top1_name": f"{btc['name']} ({btc['symbol']})",
        "top1_share": btc["market_cap"] / total * 100,
        "median_24h": float(ch.median()),
        "mcap_weighted_24h": float(
            (by_ch["change_24h"] * by_ch["market_cap"]).sum() / by_ch["market_cap"].sum()
        ),
        "gainers": int((ch > 0).sum()),
        "losers": int((ch < 0).sum()),
        "flat": int((ch == 0).sum()),
        "best": (f"{g['name']} ({g['symbol']})", g["change_24h"]),
        "worst": (f"{l_['name']} ({l_['symbol']})", l_["change_24h"]),
        "stable_n": len(stable),
        "stable_mcap": stable["market_cap"].sum(),
        "zero_volume": int((d["volume_24h"] == 0).sum()),
        "fdv_below": int((d["fdv"] < d["market_cap"] * 0.99).sum()),
        "nulls": int(
            d[
                [
                    "change_1h",
                    "change_24h",
                    "change_7d",
                    "change_30d",
                    "volume_24h",
                    "market_cap",
                    "fdv",
                ]
            ]
            .isna()
            .sum()
            .sum()
        ),
    }


def md_table(header, rows, align):
    out = ["| " + " | ".join(header) + " |", "|" + "|".join(align) + "|"]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(out)


def write_summary(path, s, latest, ctx, charts, dod=None):
    top10 = latest.dropna(subset=["market_cap"]).nlargest(10, "market_cap")
    best_name, best_v = s["best"]
    worst_name, worst_v = s["worst"]
    lines = [
        "# CoinGecko market snapshot — analytics summary",
        "",
        f"Snapshot date: **{ctx['date']}** · snapshots in database: {ctx['n_dates']} "
        f"({ctx['first_date']} → {ctx['date']}) · generated {ctx['generated']} by "
        "`python -m src.analytics`.",
        "",
        "## Key numbers",
        "",
        md_table(
            ["Metric", "Value"],
            [
                ["Coins tracked", f"{s['coins']}"],
                ["Total market cap", fmt_usd(s["total_mcap"])],
                ["Total 24h volume", fmt_usd(s["total_volume"])],
                ["Top-10 share of market cap", f"{s['top10_share']:.1f}%"],
                [f"{s['top1_name']} dominance", f"{s['top1_share']:.1f}%"],
                ["Median 24h change", fmt_pct(s["median_24h"])],
                ["Market-cap-weighted 24h change", fmt_pct(s["mcap_weighted_24h"])],
                [
                    "Gainers vs losers (24h)",
                    f"{s['gainers']} up / {s['losers']} down"
                    + (f" / {s['flat']} flat" if s["flat"] else ""),
                ],
                ["Biggest 24h gainer", f"{best_name} {fmt_pct(best_v)}"],
                ["Biggest 24h loser", f"{worst_name} {fmt_pct(worst_v)}"],
                [
                    "Likely stablecoins",
                    f"{s['stable_n']} coins, {fmt_usd(s['stable_mcap'])} market cap",
                ],
            ],
            ["---", "---:"],
        ),
        "",
        "## Top 10 by market cap",
        "",
        md_table(
            ["Rank", "Coin", "Symbol", "Price", "Market cap", "Share", "24h", "7d", "24h volume"],
            [
                [
                    int(r["rank"]),
                    r["name"],
                    r["symbol"],
                    fmt_price(r["price"]),
                    fmt_usd(r["market_cap"]),
                    f"{r['market_cap'] / s['total_mcap'] * 100:.1f}%",
                    fmt_pct(r["change_24h"]),
                    fmt_pct(r["change_7d"]),
                    fmt_usd(r["volume_24h"]),
                ]
                for _, r in top10.iterrows()
            ],
            ["---:", "---", "---", "---:", "---:", "---:", "---:", "---:", "---:"],
        ),
        "",
    ]
    if dod is not None:
        moves, entered, left_, daily, prev_date = dod
        prev_total = daily.iloc[-2]["total_mcap"]
        cur_total = daily.iloc[-1]["total_mcap"]
        up = moves.nlargest(5, "gained")
        up = up[up["gained"] > 0]
        down = moves.nsmallest(5, "gained")
        down = down[down["gained"] < 0]
        lines += [
            f"## Day-over-day ({prev_date} → {ctx['date']})",
            "",
            f"- Total market cap: {fmt_usd(prev_total)} → {fmt_usd(cur_total)} "
            f"({fmt_pct((cur_total / prev_total - 1) * 100)})",
            f"- Coins in both snapshots: {len(moves)}; entered the list: {entered}; dropped out: {left_}",
            f"- Coins whose rank changed: {int((moves['gained'] != 0).sum())}",
            "",
            md_table(
                ["Direction", "Coin", "Rank before", "Rank now", "Positions", "Market cap change"],
                [
                    [
                        label,
                        f"{r['name']} ({r['symbol']})",
                        int(r["rank_prev"]),
                        int(r["rank"]),
                        f"{int(r['gained']):+d}".replace("-", "−"),
                        fmt_pct(r["mcap_change_pct"]),
                    ]
                    for label, part in (("Climbed", up), ("Fell", down))
                    for _, r in part.iterrows()
                ],
                ["---", "---", "---:", "---:", "---:", "---:"],
            ),
            "",
        ]
    lines += ["## Charts", ""]
    lines += [f"- [{p.name}]({p.name}) — {desc}" for p, desc in charts]
    lines += [
        "",
        "## Notes",
        "",
        "- `change_*` columns are stored as percentages (4.17 = +4.17 %); money columns are USD.",
        f"- Stablecoin heuristic (same as Q5 in `sql/queries.sql`): price within "
        f"${STABLE_PRICE[0]:.2f}–${STABLE_PRICE[1]:.2f}, |24h| < {STABLE_MAX_24H}% and "
        f"|7d| < {STABLE_MAX_7D}%. It also catches tokenised funds quoted at a flat $1.00.",
        f"- Data quality on this snapshot: {s['nulls']} NULL values in metric columns, "
        f"{s['zero_volume']} coins with zero 24h volume, {s['fdv_below']} coin(s) with FDV below market cap.",
    ]
    if abs(best_v) > 100:
        lines.append(
            f"- The top gainer's move ({best_name}, {fmt_pct(best_v)}) is an extreme outlier; "
            "worth checking against the source before quoting it."
        )
    path.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    log.info("wrote %s", path)
    return path


# ----------------------------------------------------------------------------- main
def run(db_path=DEFAULT_DB, out_dir=DEFAULT_OUT):
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    df = load_snapshots(db_path)
    if df.empty:
        raise ValueError(f"no rows in market_snapshots ({db_path})")
    dates = sorted(df["snapshot_date"].unique())
    cur_date = dates[-1]
    latest = df[df["snapshot_date"] == cur_date].copy()
    ctx = {
        "date": cur_date,
        "first_date": dates[0],
        "n_dates": len(dates),
        "generated": datetime.now(UTC).strftime("%Y-%m-%d %H:%M UTC"),
        "footer": f"Source: CoinGecko top-{len(latest)} listing scraped by the project pipeline "
        f"(SQLite: market_snapshots JOIN coins)",
    }
    log.info("latest snapshot %s: %d coins", cur_date, len(latest))

    setup_style()
    charts = [
        (chart_top_market_cap(latest, ctx, out_dir), "top 15 coins by market cap (log scale)"),
        (chart_change_histogram(latest, ctx, out_dir), "distribution of 24h % changes with median"),
        (chart_gainers_losers(latest, ctx, out_dir), "top 10 gainers vs top 10 losers over 24h"),
        (
            chart_concentration(latest, ctx, out_dir),
            "top-10 vs rest share + cumulative share curve",
        ),
        (
            chart_volume_vs_mcap(latest, ctx, out_dir),
            "24h volume vs market cap, log-log, stablecoins highlighted",
        ),
        (chart_fdv_dilution(latest, ctx, out_dir), "FDV / market cap ratio for the top 20"),
    ]

    dod = None
    if len(dates) >= 2:
        prev_date = dates[-2]
        log.info(
            "%d snapshot dates found - adding day-over-day section (%s -> %s)",
            len(dates),
            prev_date,
            cur_date,
        )
        moves, entered, left_ = rank_moves(df, prev_date, cur_date)
        daily = (
            df.groupby("snapshot_date", as_index=False)["market_cap"]
            .sum()
            .rename(columns={"market_cap": "total_mcap"})
            .sort_values("snapshot_date")
        )
        p = chart_rank_movers(moves, ctx, out_dir, prev_date)
        if p:
            charts.append((p, f"biggest rank climbers/fallers {prev_date} → {cur_date}"))
        charts.append(
            (chart_total_mcap_trend(daily, ctx, out_dir), "total market cap per snapshot date")
        )
        dod = (moves, entered, left_, daily, prev_date)
    else:
        log.info("only one snapshot date - day-over-day charts skipped")
        for stale in ("07_rank_movers.png", "08_total_market_cap_trend.png"):
            if (out_dir / stale).exists():
                (out_dir / stale).unlink()
                log.info("removed stale chart %s", stale)

    summary = compute_summary(latest)
    write_summary(out_dir / "summary.md", summary, latest, ctx, charts, dod)
    log.info("done: %d charts + summary.md in %s", len(charts), out_dir)
    return charts


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Generate charts and a summary from the CoinGecko SQLite DB."
    )
    parser.add_argument(
        "--db", default=str(DEFAULT_DB), help="path to SQLite database (default: data/output.db)"
    )
    parser.add_argument(
        "--out", default=str(DEFAULT_OUT), help="output directory (default: docs/charts)"
    )
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    try:
        run(args.db, args.out)
    except (FileNotFoundError, ValueError) as exc:
        log.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
