"""CoinGecko market pipeline - interactive dashboard.

Run from the project root:
    venv/bin/streamlit run app/dashboard.py

Every number on the page comes from data/output.db, opened read-only
(see app/db.py). Each chart has an "SQL & data" expander with the exact
query behind it, and the last tab lists every query the page ran.
The page adapts to the database: tables and views are discovered through
sqlite_master, and a section whose tables are missing or empty shows an
info box instead of failing.
"""

import sys
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from app import db  # noqa: E402

st.set_page_config(page_title="CoinGecko market pipeline", layout="wide")

# ---------------------------------------------------------------------------
# Visual system (validated reference palette, light mode)
# ---------------------------------------------------------------------------
SERIES = "#257de0"  # categorical slot 1: every single-series chart
UP = "#257de0"  # diverging pole: positive change
DOWN = "#ec4647"  # diverging pole: negative change
SEGMENTS = ["#257de0", "#f47230", "#00b894", "#f2a600"]  # categorical slots 1-4
SEGMENT_INK = ["#ffffff", "#ffffff", "#ffffff", "#0b0b0b"]  # label ink inside each fill
INK = "#191919"
INK_2 = "#666666"
GRID = "#e7e7e7"
AXIS = "#c2c2c2"
SURFACE = "#ffffff"
FONT = 'system-ui, -apple-system, "Segoe UI", sans-serif'
PLOTLY_CONFIG = {"displayModeBar": False, "responsive": True}

st.markdown(
    """
<style>
.block-container {padding-top: 1.6rem;}
.seg {display: flex; gap: 2px; height: 28px; margin: 4px 0 6px 0;}
.seg div {border-radius: 4px; font-size: 12px; font-weight: 600; display: flex;
          align-items: center; padding-left: 6px; white-space: nowrap; min-width: 2px;}
.seg-legend {display: flex; flex-wrap: wrap; gap: 4px 16px; font-size: 13px; color: #666666;}
.seg-legend i {display: inline-block; width: 10px; height: 10px; border-radius: 2px;
               margin-right: 6px; vertical-align: -1px;}
div[data-testid="stMetricValue"] {font-variant-numeric: normal;}
</style>
""",
    unsafe_allow_html=True,
)

# ---------------------------------------------------------------------------
# Data access: cached, read-only, every query logged for the "SQL" views
# ---------------------------------------------------------------------------
SQL_LOG = []  # (label, sql, params) of every query this page run executed


@st.cache_data(ttl=60, show_spinner=False)
def cached_query(sql, params=()):
    return db.query(sql, params)


@st.cache_data(ttl=60, show_spinner=False)
def cached_objects():
    return db.objects()


@st.cache_data(ttl=60, show_spinner=False)
def cached_row_counts(names):
    return db.row_counts(names)


@st.cache_data(ttl=60, show_spinner=False)
def cached_csv_rows():
    return db.csv_rows(db.RAW_DIR), db.csv_rows(db.CLEAN_DIR)


def run(label, sql, params=()):
    """Execute (cached) and remember the query so the page can show it."""
    params = tuple(params)
    SQL_LOG.append((label, sql, params))
    return cached_query(sql, params)


def has(name):
    return name in OBJECTS


def table_has_rows(name):
    if not has(name):
        return False
    df = run(f"{name}: is it empty?", f'SELECT EXISTS (SELECT 1 FROM "{name}") AS has_rows;')
    return bool(df.iloc[0, 0])


# ---------------------------------------------------------------------------
# Formatting
# ---------------------------------------------------------------------------
def fmt_money(x):
    if x is None or pd.isna(x):
        return "n/a"
    a = abs(x)
    for div, suffix in ((1e12, "T"), (1e9, "B"), (1e6, "M"), (1e3, "K")):
        if a >= div:
            return f"${x / div:,.2f}{suffix}"
    return f"${x:,.2f}"


def fmt_price(p):
    if p is None or pd.isna(p):
        return "n/a"
    if p >= 1:
        return f"${p:,.2f}"
    if p >= 0.01:
        return f"${p:.4f}"
    return f"${p:.8f}".rstrip("0")


def fmt_pct(x, signed=True, digits=2):
    if x is None or pd.isna(x):
        return "n/a"
    return f"{x:+.{digits}f}%" if signed else f"{x:.{digits}f}%"


def compact(x):
    return fmt_money(x).lstrip("$")


# ---------------------------------------------------------------------------
# Chart helpers (plotly, one shared look)
# ---------------------------------------------------------------------------
def style(fig, height, x_title=None, y_title=None):
    fig.update_layout(
        height=height,
        margin=dict(l=8, r=16, t=28, b=8),
        paper_bgcolor=SURFACE,
        plot_bgcolor=SURFACE,
        font=dict(family=FONT, size=12, color=INK_2),
        hoverlabel=dict(
            bgcolor=SURFACE, bordercolor=AXIS, font=dict(family=FONT, color=INK, size=12)
        ),
        showlegend=False,
    )
    fig.update_xaxes(
        title_text=x_title,
        gridcolor=GRID,
        linecolor=AXIS,
        zeroline=False,
        ticks="",
        automargin=True,
        title_font=dict(size=12, color=INK_2),
        tickfont=dict(size=11, color=INK_2),
    )
    fig.update_yaxes(
        title_text=y_title,
        gridcolor=GRID,
        linecolor=AXIS,
        zeroline=False,
        ticks="",
        automargin=True,
        title_font=dict(size=12, color=INK_2),
        tickfont=dict(size=11, color=INK_2),
    )
    return fig


def show_chart(fig, key):
    st.plotly_chart(fig, key=key, config=PLOTLY_CONFIG, theme=None, **STRETCH)


def sql_expander(sql, params=(), data=None, label="SQL & data"):
    with st.expander(label):
        st.code(sql.strip(), language="sql")
        if params:
            st.caption("Parameters: " + ", ".join(repr(p) for p in params))
        if data is not None:
            st.dataframe(data, hide_index=True, **STRETCH)


def chart_heading(title, subtitle=None):
    st.markdown(f"**{title}**")
    if subtitle:
        st.caption(subtitle)


def hbar(df, label_col, value_col, text, hover, colors=SERIES, signed_axis=False):
    """Horizontal bars, <= 24px thick, rounded data end, value label at the tip."""
    n = len(df)
    fig = go.Figure(
        go.Bar(
            x=df[value_col],
            y=df[label_col],
            orientation="h",
            marker=dict(color=colors, cornerradius=4),
            text=text,
            textposition="outside",
            textfont=dict(color=INK, size=12),
            cliponaxis=False,
            hovertext=hover,
            hoverinfo="text",
        )
    )
    style(fig, height=max(28 * n + 24, 120))
    fig.update_layout(bargap=0.22, uniformtext=dict(mode="show", minsize=10))
    fig.update_yaxes(autorange="reversed", showgrid=False, linecolor=AXIS, tickfont=dict(color=INK))
    vals = df[value_col].astype(float)
    if signed_axis:
        span = max(abs(vals.min()), abs(vals.max()), 1e-9)
        fig.update_xaxes(
            range=[-span * 1.6, span * 1.6],
            showticklabels=False,
            showgrid=False,
            zeroline=True,
            zerolinecolor=AXIS,
            zerolinewidth=1,
        )
        fig.update_yaxes(showline=False, ticklabelstandoff=10)  # the zero line is the baseline
    else:
        fig.update_xaxes(range=[0, vals.max() * 1.18], showticklabels=False, showgrid=False)
    return fig


def line(df, x, y, y_title, hover_fmt, kind="plain"):
    """One series over snapshot dates. kind: 'money' | 'price' | 'rank' | 'pct' | 'plain'."""
    yv = df[y].astype(float)
    if kind == "money":  # show the axis in one readable unit instead of SI letters (G = billion)
        top = yv.abs().max()
        div, unit = next(
            ((d, u) for d, u in ((1e12, "T"), (1e9, "B"), (1e6, "M"), (1e3, "K")) if top >= d),
            (1, ""),
        )
        yv = yv / div
    fig = go.Figure(
        go.Scatter(
            x=df[x],
            y=yv,
            mode="lines+markers",
            line=dict(color=SERIES, width=2, shape="linear"),
            marker=dict(color=SERIES, size=9, line=dict(color=SURFACE, width=2)),
            hovertemplate="%{x}<br>%{customdata}<extra></extra>",
            customdata=[hover_fmt(v) for v in df[y]],
        )
    )
    style(fig, height=240)  # the caption above each line chart names the measure
    fig.update_xaxes(type="category", showgrid=False)
    if kind == "rank":
        lo, hi = int(yv.min()), int(yv.max())
        fig.update_yaxes(
            autorange="reversed", tickformat="d", dtick=max(1, int(np.ceil((hi - lo) / 5)))
        )
        if hi - lo < 2:
            fig.update_yaxes(autorange=None, range=[hi + 1.5, max(lo - 1.5, 0.5)])
    elif kind == "price":
        fig.update_yaxes(tickprefix="$", tickformat=",~g")
    elif kind == "pct":
        fig.update_yaxes(ticksuffix="%")
    elif kind == "money":
        fig.update_yaxes(tickprefix="$", ticksuffix=unit, tickformat=",~g")
    return fig


def segmented_bar(parts):
    """Tall segmented bar (one whole split into <= 4 parts), plain HTML.

    parts: list of (name, value). Share is printed inside a block only when
    the block is wide enough; otherwise it goes next to the name in the legend.
    """
    total = sum(v for _, v in parts) or 1
    blocks, legend = [], []
    for i, (name, value) in enumerate(parts):
        share = 100 * value / total
        if share <= 0:
            continue
        inside = share >= 7
        label = f"{share:.1f}%" if inside else ""
        tip = f"{name}: {share:.1f}% ({fmt_money(value)})"
        blocks.append(
            f'<div style="flex: {share:.4f} 1 0; background:{SEGMENTS[i]}; color:{SEGMENT_INK[i]}" '
            f'title="{tip}">{label}</div>'
        )
        extra = "" if inside else f" {share:.1f}%"
        legend.append(f'<span><i style="background:{SEGMENTS[i]}"></i>{name}{extra}</span>')
    aria = "; ".join(f"{n} {100 * v / total:.1f}%" for n, v in parts)
    return (
        f'<div class="seg" role="img" aria-label="{aria}">{"".join(blocks)}</div>'
        f'<div class="seg-legend">{"".join(legend)}</div>'
    )


def guarded(title):
    """Decorator: a failing section shows an error box; the rest of the page still renders."""

    def wrap(fn):
        def inner(*args, **kwargs):
            try:
                return fn(*args, **kwargs)
            except Exception as exc:  # never crash the whole dashboard during a demo
                st.error(
                    f"{title}: this section could not be rendered ({type(exc).__name__}: {exc})."
                )

        return inner

    return wrap


# ---------------------------------------------------------------------------
# SQL behind the dashboard
# ---------------------------------------------------------------------------
SQL_DATES = """
SELECT snapshot_date, COUNT(*) AS coins
FROM market_snapshots
GROUP BY snapshot_date
ORDER BY snapshot_date DESC;"""

SQL_DAILY_VIEW = """
SELECT *
FROM v_market_daily
ORDER BY snapshot_date;"""

# Same logic as the view, for databases that do not have it yet.
SQL_DAILY_FALLBACK = """
WITH ranked AS (
    SELECT s.snapshot_date, s.market_cap, s.volume_24h, s.change_24h, c.slug,
           ROW_NUMBER() OVER (PARTITION BY s.snapshot_date
                              ORDER BY s.market_cap DESC) AS mcap_pos
    FROM market_snapshots AS s
    JOIN coins AS c ON c.id = s.coin_id
)
SELECT snapshot_date,
       COUNT(*)                                   AS num_coins,
       SUM(market_cap)                            AS total_market_cap,
       SUM(volume_24h)                            AS total_volume_24h,
       COUNT(CASE WHEN change_24h > 0 THEN 1 END) AS gainers_24h,
       COUNT(CASE WHEN change_24h < 0 THEN 1 END) AS losers_24h,
       ROUND(100.0 * SUM(CASE WHEN mcap_pos <= 10 THEN market_cap END)
             / NULLIF(SUM(market_cap), 0), 2)     AS top10_share_pct,
       ROUND(100.0 * SUM(CASE WHEN slug = 'bitcoin' THEN market_cap END)
             / NULLIF(SUM(market_cap), 0), 2)     AS btc_dominance_pct
FROM ranked
GROUP BY snapshot_date
ORDER BY snapshot_date;"""

SQL_CONCENTRATION = """
WITH ranked AS (
    SELECT c.slug, s.market_cap,
           ROW_NUMBER() OVER (ORDER BY s.market_cap DESC) AS pos
    FROM market_snapshots AS s
    JOIN coins AS c ON c.id = s.coin_id
    WHERE s.snapshot_date = ? AND s.market_cap IS NOT NULL
)
SELECT CASE
           WHEN slug = 'bitcoin'  THEN 'Bitcoin'
           WHEN slug = 'ethereum' THEN 'Ethereum'
           WHEN pos <= 10         THEN 'Rest of top 10'
           ELSE                        'Coins 11+'
       END             AS part,
       SUM(market_cap) AS market_cap,
       COUNT(*)        AS coins
FROM ranked
GROUP BY part;"""

SQL_MOVERS = """
SELECT c.name, c.symbol, s.rank, s.price, s.change_24h
FROM market_snapshots AS s
JOIN coins AS c ON c.id = s.coin_id
WHERE s.snapshot_date = ? AND s.rank <= 100 AND s.change_24h IS NOT NULL
ORDER BY s.change_24h {order}
LIMIT 5;"""

SQL_TOP_N = """
SELECT c.name, c.symbol, s.rank, s.market_cap
FROM market_snapshots AS s
JOIN coins AS c ON c.id = s.coin_id
WHERE s.snapshot_date = ? AND s.market_cap IS NOT NULL
ORDER BY s.market_cap DESC
LIMIT ?;"""

SQL_CHANGE_24H = """
SELECT c.name, c.symbol, s.change_24h
FROM market_snapshots AS s
JOIN coins AS c ON c.id = s.coin_id
WHERE s.snapshot_date = ? AND s.change_24h IS NOT NULL;"""

SQL_SCATTER = """
SELECT c.name, c.symbol, s.rank, s.market_cap, s.volume_24h,
       ROUND(100.0 * s.volume_24h / s.market_cap, 2) AS turnover_pct
FROM market_snapshots AS s
JOIN coins AS c ON c.id = s.coin_id
WHERE s.snapshot_date = ? AND s.market_cap > 0 AND s.volume_24h > 0
ORDER BY s.market_cap DESC;"""

SQL_MARKET_TABLE = """
SELECT s.rank, c.name, c.symbol, s.price,
       s.change_1h, s.change_24h, s.change_7d, s.change_30d,
       s.volume_24h, s.market_cap, s.fdv,
       ROUND(100.0 * s.market_cap / SUM(s.market_cap) OVER (), 4) AS market_share_pct
FROM market_snapshots AS s
JOIN coins AS c ON c.id = s.coin_id
WHERE s.snapshot_date = ?
ORDER BY s.rank;"""

SQL_COIN_LIST = """
SELECT c.id AS coin_id, c.name, c.symbol, s.rank
FROM market_snapshots AS s
JOIN coins AS c ON c.id = s.coin_id
WHERE s.snapshot_date = ?
ORDER BY s.rank;"""

SQL_COIN_ROW = """
SELECT c.name, c.symbol, c.slug, s.*
FROM market_snapshots AS s
JOIN coins AS c ON c.id = s.coin_id
WHERE s.coin_id = ? AND s.snapshot_date = ?;"""

SQL_COIN_HISTORY = """
SELECT snapshot_date, rank, price, market_cap, volume_24h, change_24h
FROM market_snapshots
WHERE coin_id = ?
ORDER BY snapshot_date;"""

SQL_COIN_DAILY_CHANGE = """
SELECT snapshot_date, prev_snapshot_date, days_since_prev,
       rank, prev_rank, rank_change, price_change_pct, market_cap_change_pct
FROM v_coin_daily_change
WHERE coin_id = ? AND prev_snapshot_date IS NOT NULL
ORDER BY snapshot_date DESC;"""

SQL_COIN_CATEGORIES = """
SELECT cat.name AS category, cs.rank, cs.market_cap, cs.change_24h
FROM coin_categories AS cc
JOIN categories AS cat ON cat.id = cc.category_id
JOIN category_snapshots AS cs
  ON cs.category_id = cc.category_id AND cs.snapshot_date = cc.snapshot_date
WHERE cc.coin_id = ? AND cc.snapshot_date = ?
ORDER BY cs.market_cap DESC;"""

SQL_CATEGORY_DATES = """
SELECT snapshot_date, COUNT(*) AS categories
FROM category_snapshots
GROUP BY snapshot_date
ORDER BY snapshot_date DESC;"""

SQL_CATEGORY_TOP = """
SELECT cat.name, cs.rank, cs.market_cap, cs.num_coins
FROM category_snapshots AS cs
JOIN categories AS cat ON cat.id = cs.category_id
WHERE cs.snapshot_date = ? AND cs.market_cap IS NOT NULL
ORDER BY cs.market_cap DESC
LIMIT ?;"""

SQL_CATEGORY_MOVERS = """
WITH big AS (            -- only the N largest categories, so tiny ones
    SELECT cat.name, cs.market_cap, cs.change_24h   -- don't dominate the extremes
    FROM category_snapshots AS cs
    JOIN categories AS cat ON cat.id = cs.category_id
    WHERE cs.snapshot_date = ?
      AND cs.market_cap IS NOT NULL AND cs.change_24h IS NOT NULL
    ORDER BY cs.market_cap DESC
    LIMIT ?
),
ranked AS (
    SELECT *,
           ROW_NUMBER() OVER (ORDER BY change_24h DESC) AS best,
           ROW_NUMBER() OVER (ORDER BY change_24h ASC)  AS worst
    FROM big
)
SELECT name, market_cap, change_24h
FROM ranked
WHERE best <= 10 OR worst <= 10
ORDER BY change_24h DESC;"""

SQL_CATEGORY_TABLE = """
SELECT cs.rank, cat.name, cs.market_cap, cs.volume_24h,
       cs.change_1h, cs.change_24h, cs.change_7d, cs.num_coins
FROM category_snapshots AS cs
JOIN categories AS cat ON cat.id = cs.category_id
WHERE cs.snapshot_date = ?
ORDER BY cs.market_cap DESC;"""

SQL_RUNS_VIEW = """
SELECT *
FROM v_run_history
ORDER BY run_no DESC;"""

SQL_RUNS_TABLE = """
SELECT *
FROM pipeline_runs
ORDER BY started_at DESC;"""

SQL_QUALITY = """
SELECT check_name, severity, passed, details
FROM quality_results
WHERE run_id = ?
ORDER BY passed,
         CASE severity WHEN 'error' THEN 0 WHEN 'warning' THEN 1 ELSE 2 END,
         check_name;"""

SQL_QUALITY_ANY = """
SELECT run_id, COUNT(*) AS checks
FROM quality_results
GROUP BY run_id;"""

# ---------------------------------------------------------------------------
# Header: one filter row above everything it scopes
# ---------------------------------------------------------------------------
v = tuple(int(p) for p in st.__version__.split(".")[:2])
STRETCH = {"width": "stretch"} if v >= (1, 50) else {"use_container_width": True}

try:
    OBJECTS = cached_objects()
except Exception as exc:
    st.title("CoinGecko market pipeline")
    st.error(f"Cannot open the database read-only at `{db.DB_PATH}`: {exc}")
    st.info("Run the pipeline first (python -m src.pipeline) so data/output.db exists.")
    st.stop()

head_l, head_date, head_btn = st.columns([5, 2, 1], vertical_alignment="bottom")
with head_l:
    st.title("CoinGecko market pipeline")
    st.caption(
        "Selenium scrape → pandas clean → quality checks → SQLite load, orchestrated by Apache Airflow. "
        f"Every figure below is queried live from `{db.DB_PATH.relative_to(db.ROOT) if db.DB_PATH.is_relative_to(db.ROOT) else db.DB_PATH}` "
        "(read-only connection)."
    )

DATES = pd.DataFrame(columns=["snapshot_date", "coins"])
if table_has_rows("market_snapshots") and has("coins"):
    DATES = run("Snapshot dates", SQL_DATES)
date_list = DATES["snapshot_date"].tolist()

with head_date:
    SEL_DATE = (
        st.selectbox(
            "Snapshot date",
            date_list,
            index=0,
            disabled=not date_list,
            help="Scopes every tab. Newest first.",
        )
        if date_list
        else None
    )
    if not date_list:
        st.selectbox("Snapshot date", ["no snapshots yet"], disabled=True)
with head_btn:
    if st.button("Refresh data", help="Clear the 60 s query cache and re-read the database"):
        st.cache_data.clear()
        st.rerun()

PREV_DATE = None
if SEL_DATE is not None:
    older = [d for d in date_list if d < SEL_DATE]
    PREV_DATE = max(older) if older else None

tab_overview, tab_market, tab_coin, tab_cat, tab_pipe = st.tabs(
    ["Overview", "Market", "Coin explorer", "Categories", "Pipeline & data quality"]
)


def need_market():
    if SEL_DATE is None:
        st.info(
            "No market snapshots in the database yet: `market_snapshots` is missing or empty. "
            "Run the pipeline once and press Refresh data."
        )
        return False
    return True


# ---------------------------------------------------------------------------
# 1. Overview
# ---------------------------------------------------------------------------
@guarded("Overview")
def render_overview():
    if not need_market():
        return
    if has("v_market_daily"):
        daily_sql, src = SQL_DAILY_VIEW, "view v_market_daily"
    else:
        daily_sql, src = SQL_DAILY_FALLBACK, "base tables (view v_market_daily not found)"
    daily = run("Daily market KPIs", daily_sql)
    cur = daily[daily["snapshot_date"] == SEL_DATE].iloc[0]
    prev = daily[daily["snapshot_date"] == PREV_DATE].iloc[0] if PREV_DATE else None

    def delta(col, kind):
        if prev is None or pd.isna(prev[col]) or pd.isna(cur[col]):
            return None
        if kind == "pct_change":
            return f"{100 * (cur[col] - prev[col]) / prev[col]:+.2f}%" if prev[col] else None
        if kind == "pp":
            return f"{cur[col] - prev[col]:+.2f} pp"
        return f"{int(cur[col] - prev[col]):+d}"

    vs = f"vs {PREV_DATE}" if PREV_DATE else None
    info = dict(
        delta_color="off", delta_arrow="off", border=True
    )  # informational sub-line, no arrow
    tiles = st.columns(6)
    tiles[0].metric(
        "Coins tracked",
        f"{int(cur['num_coins']):,}",
        delta("num_coins", "abs"),
        delta_description=vs,
        delta_color="off",
        border=True,
        help="Rows in market_snapshots for the selected date",
    )
    tiles[1].metric(
        "Snapshot dates",
        f"{len(date_list)}",
        f"{min(date_list)} → {max(date_list)}" if len(date_list) > 1 else f"only {date_list[0]}",
        help="Distinct snapshot_date values in market_snapshots",
        **info,
    )
    tiles[2].metric(
        "Total market cap",
        fmt_money(cur["total_market_cap"]),
        delta("total_market_cap", "pct_change"),
        delta_description=vs,
        border=True,
        help="Sum over the tracked coins only (top 300), not the whole crypto market",
    )
    tiles[3].metric(
        "24h volume",
        fmt_money(cur["total_volume_24h"]),
        delta("total_volume_24h", "pct_change"),
        delta_description=vs,
        border=True,
        help="Sum of 24h trading volume over the tracked coins",
    )
    tiles[4].metric(
        "Top-10 share",
        fmt_pct(cur["top10_share_pct"], signed=False),
        delta("top10_share_pct", "pp"),
        delta_description=vs,
        delta_color="off",
        border=True,
        help="Market cap of the 10 largest coins / total tracked market cap",
    )
    g, l_ = int(cur["gainers_24h"]), int(cur["losers_24h"])
    tiles[5].metric(
        "Gainers / losers (24h)",
        f"{g} / {l_}",
        f"{100 * g / max(g + l_, 1):.0f}% of coins rose",
        help="Coins with change_24h > 0 vs < 0 (flat or missing are neither)",
        **info,
    )
    st.caption(f"KPIs from {src}. Deltas compare with the previous snapshot date when one exists.")

    # Concentration: tall segmented bar
    st.write("")
    conc = run("Market-cap concentration", SQL_CONCENTRATION, (SEL_DATE,))
    order = ["Bitcoin", "Ethereum", "Rest of top 10", "Coins 11+"]
    conc = conc.set_index("part").reindex(order).dropna(subset=["market_cap"]).reset_index()
    chart_heading("Market-cap concentration", f"Share of the tracked market cap on {SEL_DATE}")
    st.markdown(
        segmented_bar(list(zip(conc["part"], conc["market_cap"], strict=False))),
        unsafe_allow_html=True,
    )
    sql_expander(SQL_CONCENTRATION, (SEL_DATE,), conc)

    # Movers
    st.write("")
    left, right = st.columns(2)
    for col, order_kw, title in (
        (left, "DESC", "Top 5 gainers (24h)"),
        (right, "ASC", "Top 5 losers (24h)"),
    ):
        with col:
            sql = SQL_MOVERS.format(order=order_kw)
            df = run(title, sql, (SEL_DATE,))
            chart_heading(title, "Among the top 100 coins by rank")
            st.dataframe(
                df,
                hide_index=True,
                **STRETCH,
                column_config={
                    "name": "Coin",
                    "symbol": "Symbol",
                    "rank": "Rank",
                    "price": st.column_config.NumberColumn("Price", format="$%.6g"),
                    "change_24h": st.column_config.NumberColumn("24h change", format="%+.2f%%"),
                },
            )
            sql_expander(sql, (SEL_DATE,), label="SQL")

    # Over time
    st.write("")
    chart_heading("Tracked market over time", f"One point per snapshot date, from {src}")
    if len(daily) < 2:
        st.info(
            f"Only one snapshot date ({daily['snapshot_date'].iloc[0]}) is loaded, so there is no trend yet. "
            "These charts fill in automatically after the next daily pipeline run."
        )
    else:
        c1, c2 = st.columns(2)
        with c1:
            st.caption("Total market cap")
            show_chart(
                line(daily, "snapshot_date", "total_market_cap", "Market cap", fmt_money, "money"),
                "ov_mcap",
            )
        with c2:
            st.caption("Top-10 share of market cap (%)")
            show_chart(
                line(
                    daily,
                    "snapshot_date",
                    "top10_share_pct",
                    "Top-10 share",
                    lambda x: fmt_pct(x, signed=False),
                    "pct",
                ),
                "ov_top10",
            )
        sql_expander(daily_sql, (), daily)


# ---------------------------------------------------------------------------
# 2. Market
# ---------------------------------------------------------------------------
@guarded("Market")
def render_market():
    if not need_market():
        return
    top_n = st.slider("Coins in the market-cap chart", 5, 30, 15, step=5)
    left, right = st.columns(2, gap="large")

    with left:
        top = run("Top N by market cap", SQL_TOP_N, (SEL_DATE, top_n))
        chart_heading(f"Top {top_n} coins by market cap", f"Snapshot {SEL_DATE}")
        fig = hbar(
            top,
            "name",
            "market_cap",
            text=[fmt_money(x) for x in top["market_cap"]],
            hover=[
                f"#{r} {n} ({s})<br>Market cap {fmt_money(m)}"
                for r, n, s, m in zip(
                    top["rank"], top["name"], top["symbol"], top["market_cap"], strict=False
                )
            ],
        )
        show_chart(fig, "mk_top")
        sql_expander(SQL_TOP_N, (SEL_DATE, top_n), top)

    with right:
        ch = run("24h change distribution", SQL_CHANGE_24H, (SEL_DATE,))
        vals = ch["change_24h"].astype(float).to_numpy()
        chart_heading(
            "Distribution of 24h price change",
            f"{len(vals)} coins, snapshot {SEL_DATE}; bins left of 0 fell, right of 0 rose",
        )
        if len(vals) == 0:
            st.info("No 24h change values for this date.")
        else:
            q1, q99 = np.percentile(vals, [1, 99])
            span = max(q99 - q1, 2.0)
            w = next((s for s in (0.25, 0.5, 1, 2, 5, 10, 20) if span / s <= 40), 50)
            lo = np.floor(min(q1, -w) / w) * w
            hi = np.ceil(max(q99, w) / w) * w
            n_out = int(((vals < lo) | (vals > hi)).sum())
            edges = np.arange(lo, hi + w / 2, w)
            counts, edges = np.histogram(np.clip(vals, lo, hi), bins=edges)
            centers = edges[:-1] + w / 2
            fig = go.Figure(
                go.Bar(
                    x=centers,
                    y=counts,
                    width=w * 0.88,
                    marker=dict(color=[UP if c > 0 else DOWN for c in centers], cornerradius=4),
                    customdata=np.stack([edges[:-1], edges[1:]], axis=1),
                    hovertemplate="%{customdata[0]:+.2f}% to %{customdata[1]:+.2f}%<br>%{y} coins<extra></extra>",
                )
            )
            style(fig, height=max(28 * top_n + 24, 300), x_title="24h change (%)", y_title="Coins")
            fig.update_xaxes(ticksuffix="%", showgrid=False)
            fig.add_vline(x=0, line_color=INK_2, line_width=1)
            med = float(np.median(vals))
            fig.add_annotation(
                x=med,
                y=1,
                yref="paper",
                text=f"median {med:+.2f}%",
                showarrow=False,
                font=dict(color=INK, size=12),
                yanchor="bottom",
                xanchor="left",
            )
            fig.add_vline(x=med, line_color=AXIS, line_width=1)
            show_chart(fig, "mk_hist")
            if n_out:
                st.caption(
                    f"{n_out} outlier(s) beyond {lo:+.0f}% … {hi:+.0f}% are counted in the edge bins."
                )
        sql_expander(SQL_CHANGE_24H, (SEL_DATE,), ch)

    st.write("")
    sc = run("Volume vs market cap", SQL_SCATTER, (SEL_DATE,))
    chart_heading(
        "24h volume vs market cap (log-log)",
        f"Each dot is a coin on {SEL_DATE}; at the same market cap, a higher dot trades a larger share "
        "of its value per day. The five largest coins are labelled; hover for details.",
    )
    labels = ["" for _ in range(len(sc))]
    for i in range(min(5, len(sc))):
        labels[i] = sc["symbol"].iloc[i]
    fig = go.Figure(
        go.Scatter(
            x=sc["market_cap"],
            y=sc["volume_24h"],
            mode="markers+text",
            text=labels,
            textposition="top center",
            textfont=dict(color=INK, size=11),
            marker=dict(color=SERIES, size=9, opacity=0.75, line=dict(color=SURFACE, width=1.5)),
            customdata=np.stack(
                [
                    sc["name"],
                    sc["symbol"],
                    sc["rank"],
                    [fmt_money(x) for x in sc["market_cap"]],
                    [fmt_money(x) for x in sc["volume_24h"]],
                    sc["turnover_pct"],
                ],
                axis=1,
            ),
            hovertemplate=(
                "<b>%{customdata[0]}</b> (%{customdata[1]}), rank #%{customdata[2]}<br>"
                "Market cap %{customdata[3]}<br>24h volume %{customdata[4]}<br>"
                "Volume / market cap %{customdata[5]}%<extra></extra>"
            ),
        )
    )
    style(
        fig,
        height=440,
        x_title="Market cap (USD, log scale)",
        y_title="24h volume (USD, log scale)",
    )

    def decades(series):
        lo, hi = np.floor(np.log10(series.min())), np.ceil(np.log10(series.max()))
        vals = [10.0**k for k in range(int(lo), int(hi) + 1)]
        return vals, [fmt_money(x).replace(".00", "") for x in vals]

    if len(sc):
        xv, xt = decades(sc["market_cap"])
        yv, yt = decades(sc["volume_24h"])
        fig.update_xaxes(type="log", tickvals=xv, ticktext=xt, showgrid=True)
        fig.update_yaxes(type="log", tickvals=yv, ticktext=yt)
    fig.update_layout(hovermode="closest", hoverdistance=12)
    show_chart(fig, "mk_scatter")
    sql_expander(SQL_SCATTER, (SEL_DATE,), sc)

    st.write("")
    table = run("Market table", SQL_MARKET_TABLE, (SEL_DATE,))
    chart_heading(
        f"All coins on {SEL_DATE}",
        "Click a column header to sort; type to filter by name or symbol.",
    )
    search = st.text_input(
        "Search coins", placeholder="e.g. bitcoin, ETH, sol", label_visibility="collapsed"
    )
    if search:
        s = search.strip().lower()
        table = table[
            table["name"].str.lower().str.contains(s, regex=False)
            | table["symbol"].str.lower().str.contains(s, regex=False)
        ]
    st.dataframe(
        table,
        hide_index=True,
        height=420,
        **STRETCH,
        column_config={
            "rank": st.column_config.NumberColumn("Rank", format="%d"),
            "name": "Coin",
            "symbol": "Symbol",
            "price": st.column_config.NumberColumn("Price", format="$%.6g"),
            "change_1h": st.column_config.NumberColumn("1h", format="%+.2f%%"),
            "change_24h": st.column_config.NumberColumn("24h", format="%+.2f%%"),
            "change_7d": st.column_config.NumberColumn("7d", format="%+.2f%%"),
            "change_30d": st.column_config.NumberColumn("30d", format="%+.2f%%"),
            "volume_24h": st.column_config.NumberColumn("24h volume (USD)", format="compact"),
            "market_cap": st.column_config.NumberColumn("Market cap (USD)", format="compact"),
            "fdv": st.column_config.NumberColumn("FDV (USD)", format="compact"),
            "market_share_pct": st.column_config.ProgressColumn(
                "Share of tracked cap",
                format="%.2f%%",
                min_value=0.0,
                max_value=float(max(table["market_share_pct"].max(), 1.0)) if len(table) else 100.0,
            ),
        },
    )
    st.caption(f"{len(table)} row(s) shown.")
    sql_expander(SQL_MARKET_TABLE, (SEL_DATE,), label="SQL")


# ---------------------------------------------------------------------------
# 3. Coin explorer
# ---------------------------------------------------------------------------
@guarded("Coin explorer")
def render_coin():
    if not need_market():
        return
    coins = run("Coin picker", SQL_COIN_LIST, (SEL_DATE,))
    if coins.empty:
        st.info("No coins for this date.")
        return
    options = coins["coin_id"].tolist()
    names = {r.coin_id: f"#{r.rank}  {r.name} ({r.symbol})" for r in coins.itertuples()}
    coin_id = st.selectbox("Coin", options, format_func=lambda i: names[i], index=0)

    row = run("Selected coin", SQL_COIN_ROW, (coin_id, SEL_DATE)).iloc[0]
    st.subheader(f"{row['name']} ({row['symbol']})")
    st.caption(
        f"Rank #{int(row['rank'])} on {SEL_DATE} · slug `{row['slug']}` · scraped at {row['scraped_at']}"
    )

    m = st.columns(6)
    m[0].metric("Price", fmt_price(row["price"]), border=True)
    m[1].metric("Rank", f"#{int(row['rank'])}", border=True)
    m[2].metric("Market cap", fmt_money(row["market_cap"]), border=True)
    m[3].metric("24h volume", fmt_money(row["volume_24h"]), border=True)
    m[4].metric("Fully diluted valuation", fmt_money(row["fdv"]), border=True)
    turnover = (
        100 * row["volume_24h"] / row["market_cap"]
        if pd.notna(row["volume_24h"]) and row["market_cap"]
        else None
    )
    m[5].metric(
        "Volume / market cap",
        fmt_pct(turnover, signed=False),
        border=True,
        help="Share of the market cap traded in 24h (liquidity)",
    )

    left, right = st.columns([2, 3], gap="large")
    with left:
        chart_heading("Price change by horizon", f"As scraped on {SEL_DATE}")
        hz = pd.DataFrame(
            {
                "horizon": ["1 hour", "24 hours", "7 days", "30 days"],
                "change": [
                    row["change_1h"],
                    row["change_24h"],
                    row["change_7d"],
                    row["change_30d"],
                ],
            }
        ).dropna()
        if hz.empty:
            st.info("No change values for this coin.")
        else:
            fig = hbar(
                hz,
                "horizon",
                "change",
                text=[fmt_pct(x) for x in hz["change"]],
                hover=[
                    f"{h}: {fmt_pct(x)}" for h, x in zip(hz["horizon"], hz["change"], strict=False)
                ],
                colors=[UP if x > 0 else DOWN for x in hz["change"]],
                signed_axis=True,
            )
            show_chart(fig, "coin_hz")
        sql_expander(SQL_COIN_ROW, (coin_id, SEL_DATE), pd.DataFrame([row]))

    with right:
        hist = run("Coin history", SQL_COIN_HISTORY, (coin_id,))
        chart_heading("History", f"{len(hist)} snapshot(s) of this coin in the database")
        if len(hist) < 2:
            st.info(
                "History charts need at least two snapshot dates for this coin. "
                f"So far there is only {hist['snapshot_date'].iloc[0] if len(hist) else 'none'}; "
                "the next daily pipeline run adds the second point."
            )
        else:
            h1, h2 = st.columns(2)
            with h1:
                st.caption("Price (USD)")
                show_chart(
                    line(hist, "snapshot_date", "price", "Price", fmt_price, "price"), "coin_price"
                )
            with h2:
                st.caption("Market cap rank (1 = largest)")
                show_chart(
                    line(hist, "snapshot_date", "rank", "Rank", lambda x: f"#{int(x)}", "rank"),
                    "coin_rank",
                )
            st.caption("Market cap (USD)")
            show_chart(
                line(hist, "snapshot_date", "market_cap", "Market cap", fmt_money, "money"),
                "coin_mcap",
            )
        sql_expander(SQL_COIN_HISTORY, (coin_id,), hist)

    if has("v_coin_daily_change") and len(hist) >= 2:
        chg = run("Coin day-over-day change", SQL_COIN_DAILY_CHANGE, (coin_id,))
        chart_heading(
            "Day-over-day change", "From view v_coin_daily_change (LAG() over each coin's history)"
        )
        st.dataframe(chg, hide_index=True, **STRETCH)
        sql_expander(SQL_COIN_DAILY_CHANGE, (coin_id,), label="SQL")

    if table_has_rows("coin_categories") and has("categories") and has("category_snapshots"):
        cat_dates = run("Category dates", SQL_CATEGORY_DATES)["snapshot_date"].tolist()
        cdate = SEL_DATE if SEL_DATE in cat_dates else (max(cat_dates) if cat_dates else None)
        if cdate:
            cats = run("Categories of the coin", SQL_COIN_CATEGORIES, (coin_id, cdate))
            chart_heading(
                "Categories listing this coin among their top coins", f"Category snapshot {cdate}"
            )
            if cats.empty:
                st.caption("None: this coin is not among the listed top coins of any category.")
            else:
                st.dataframe(
                    cats,
                    hide_index=True,
                    **STRETCH,
                    column_config={
                        "market_cap": st.column_config.NumberColumn(
                            "Category market cap (USD)", format="compact"
                        ),
                        "change_24h": st.column_config.NumberColumn("24h", format="%+.2f%%"),
                    },
                )
            sql_expander(SQL_COIN_CATEGORIES, (coin_id, cdate), label="SQL")


# ---------------------------------------------------------------------------
# 4. Categories
# ---------------------------------------------------------------------------
@guarded("Categories")
def render_categories():
    if not (has("categories") and has("category_snapshots")):
        st.info(
            "Category data is not in this database yet (tables `categories` / `category_snapshots` "
            "not found). This tab fills in once the category scraper has loaded a snapshot."
        )
        return
    if not table_has_rows("category_snapshots"):
        st.info(
            "Tables `categories` and `category_snapshots` exist but are still empty. "
            "Run the pipeline with the category step and press Refresh data."
        )
        return
    cat_dates = run("Category dates", SQL_CATEGORY_DATES)
    dates = cat_dates["snapshot_date"].tolist()
    cdate = SEL_DATE if SEL_DATE in dates else dates[0]
    if cdate != SEL_DATE:
        st.caption(f"No category snapshot for {SEL_DATE}; showing the latest one, {cdate}.")
    n_cats = int(cat_dates.loc[cat_dates["snapshot_date"] == cdate, "categories"].iloc[0])
    st.caption(
        f"{n_cats} categories on {cdate}. Categories overlap (one coin can sit in many), "
        "so their market caps do not add up to the market total."
    )

    top_n = st.slider("Categories in the market-cap chart", 5, 25, 15, step=5)
    left, right = st.columns(2, gap="large")
    with left:
        top = run("Top categories by market cap", SQL_CATEGORY_TOP, (cdate, top_n))
        chart_heading(f"Top {top_n} categories by market cap", f"Category snapshot {cdate}")
        if top.empty:
            st.info("No market-cap values for this date.")
        else:
            fig = hbar(
                top,
                "name",
                "market_cap",
                text=[fmt_money(x) for x in top["market_cap"]],
                hover=[
                    f"{n}<br>Market cap {fmt_money(m)}<br>{'' if pd.isna(c) else int(c)} coins"
                    for n, m, c in zip(
                        top["name"], top["market_cap"], top["num_coins"], strict=False
                    )
                ],
            )
            show_chart(fig, "cat_top")
        sql_expander(SQL_CATEGORY_TOP, (cdate, top_n), top)
    with right:
        pool = 50
        mv = run("Category 24h movers", SQL_CATEGORY_MOVERS, (cdate, pool))
        chart_heading(
            "Best and worst 24h change", f"10 best and 10 worst among the {pool} largest categories"
        )
        if mv.empty:
            st.info("No 24h change values for this date.")
        else:
            fig = hbar(
                mv,
                "name",
                "change_24h",
                text=[fmt_pct(x) for x in mv["change_24h"]],
                hover=[
                    f"{n}<br>24h {fmt_pct(x)}<br>Market cap {fmt_money(m)}"
                    for n, x, m in zip(mv["name"], mv["change_24h"], mv["market_cap"], strict=False)
                ],
                colors=[UP if x > 0 else DOWN for x in mv["change_24h"]],
                signed_axis=True,
            )
            show_chart(fig, "cat_movers")
        sql_expander(SQL_CATEGORY_MOVERS, (cdate, pool), mv)

    table = run("Category table", SQL_CATEGORY_TABLE, (cdate,))
    chart_heading(f"All categories on {cdate}")
    st.dataframe(
        table,
        hide_index=True,
        height=380,
        **STRETCH,
        column_config={
            "rank": "Rank",
            "name": "Category",
            "market_cap": st.column_config.NumberColumn("Market cap (USD)", format="compact"),
            "volume_24h": st.column_config.NumberColumn("24h volume (USD)", format="compact"),
            "change_1h": st.column_config.NumberColumn("1h", format="%+.2f%%"),
            "change_24h": st.column_config.NumberColumn("24h", format="%+.2f%%"),
            "change_7d": st.column_config.NumberColumn("7d", format="%+.2f%%"),
            "num_coins": "Coins",
        },
    )
    sql_expander(SQL_CATEGORY_TABLE, (cdate,), label="SQL")


# ---------------------------------------------------------------------------
# 5. Pipeline & data quality
# ---------------------------------------------------------------------------
PIPELINE_DOT = """
digraph {
  rankdir=LR; bgcolor="transparent";
  node [shape=box, style="rounded,filled", fillcolor="#f9f9f9", color="#c2c2c2",
        fontname="Helvetica", fontsize=11, fontcolor="#191919", margin="0.15,0.08"];
  edge [color="#666666", arrowsize=0.7];
  scrape  [label="scrape\\nSelenium · src/scraper.py\\n→ data/raw/<date>.csv"];
  clean   [label="clean\\npandas · src/cleaner.py\\n→ data/clean/<date>.csv"];
  validate[label="validate\\nsrc/quality.py\\n→ quality_results"];
  load    [label="load\\nsrc/loader.py\\n→ data/output.db"];
  report  [label="report\\nsummary + views"];
  dash    [label="dashboard\\napp/dashboard.py\\n(read-only)", fillcolor="#cce3fd", color="#257de0"];
  scrape -> clean -> validate -> load -> report;
  load -> dash [style=dashed];
  subgraph cluster_af { label="Airflow DAG coingecko_pipeline (dags/coingecko_dag.py)"; fontname="Helvetica";
    fontsize=11; fontcolor="#666666"; color="#e7e7e7"; style=rounded; scrape; clean; validate; load; report; }
}
"""


@guarded("Pipeline & data quality")
def render_pipeline():
    chart_heading(
        "Pipeline end-to-end", "Airflow tasks in order; the dashboard only reads the database"
    )
    st.graphviz_chart(PIPELINE_DOT, **STRETCH)

    # Reconciliation raw CSV -> clean CSV -> DB rows, per date
    chart_heading(
        "Row reconciliation per snapshot date",
        "Rows in `data/raw/*.csv` → `data/clean/*.csv` → `market_snapshots`. "
        "Differences are rows the cleaner dropped or the loader rejected.",
    )
    raw, clean = cached_csv_rows()
    db_rows = dict(zip(DATES["snapshot_date"], DATES["coins"], strict=False))
    all_dates = sorted(set(raw) | set(clean) | set(db_rows), reverse=True)
    if not all_dates:
        st.info("No CSV files and no snapshots yet.")
    else:
        rec = pd.DataFrame(
            {
                "snapshot_date": all_dates,
                "raw_csv_rows": [raw.get(d) for d in all_dates],
                "clean_csv_rows": [clean.get(d) for d in all_dates],
                "rows_in_db": [db_rows.get(d) for d in all_dates],
            }
        )
        rec["dropped_by_cleaner"] = rec["raw_csv_rows"] - rec["clean_csv_rows"]
        st.dataframe(rec, hide_index=True, **STRETCH)
        sql_expander(SQL_DATES, (), label="SQL (rows_in_db)")

    # Pipeline runs
    st.write("")
    chart_heading("Pipeline runs", "Audit log written by every Airflow / CLI run")
    runs = None
    if has("pipeline_runs") and table_has_rows("pipeline_runs"):
        runs_sql = SQL_RUNS_VIEW if has("v_run_history") else SQL_RUNS_TABLE
        runs = run("Pipeline runs", runs_sql)
        total = len(runs)
        ok = int((runs["status"] == "success").sum())
        failed = int((runs["status"] == "failed").sum())
        last = runs.sort_values("started_at").iloc[-1]
        k = st.columns(4)
        k[0].metric("Runs logged", f"{total}", border=True)
        k[1].metric(
            "Succeeded",
            f"{ok}",
            f"{100 * ok / total:.0f}% success rate",
            delta_color="off",
            delta_arrow="off",
            border=True,
        )
        k[2].metric("Failed", f"{failed}", border=True)
        icon = {"success": "✓", "failed": "✗", "running": "…"}.get(last["status"], "")
        k[3].metric(
            "Last run",
            f"{icon} {last['status']}",
            f"started {str(last['started_at'])[:19]}",
            delta_color="off",
            delta_arrow="off",
            border=True,
        )
        shown = runs.copy()
        shown.insert(
            0,
            "result",
            shown["status"]
            .map({"success": "✓ success", "failed": "✗ failed", "running": "… running"})
            .fillna(shown["status"]),
        )
        shown = shown.drop(columns=["status"])
        st.dataframe(shown, hide_index=True, **STRETCH)
        sql_expander(runs_sql, (), label="SQL")
    elif has("pipeline_runs"):
        st.info(
            "Table `pipeline_runs` exists but has no rows yet. It fills on the next pipeline run."
        )
    else:
        st.info(
            "Table `pipeline_runs` is not in this database yet (older schema). "
            "Run tracking appears after the schema migration."
        )

    # Quality results
    st.write("")
    chart_heading(
        "Data-quality checks", "Results of src/quality.py, stored per run in quality_results"
    )
    if has("quality_results") and table_has_rows("quality_results"):
        qa = run("Runs with quality results", SQL_QUALITY_ANY)
        run_ids = qa["run_id"].tolist()
        if runs is not None:  # newest first, as in the runs table
            ordered = [
                r
                for r in runs.sort_values("started_at", ascending=False)["run_id"]
                if r in set(run_ids)
            ]
            run_ids = ordered + [r for r in run_ids if r not in set(ordered)]
        rid = st.selectbox("Run", run_ids, index=0)
        qr = run("Quality results of a run", SQL_QUALITY, (rid,))
        n_pass = int(qr["passed"].sum())
        n_fail = len(qr) - n_pass
        hard = int(((qr["passed"] == 0) & (qr["severity"] == "error")).sum())
        k = st.columns(3)
        k[0].metric("Checks passed", f"{n_pass} / {len(qr)}", border=True)
        k[1].metric("Checks failed", f"{n_fail}", border=True)
        k[2].metric(
            "Failed hard (error) rules",
            f"{hard}",
            border=True,
            help="A failed 'error' rule stops the load; warnings and info do not",
        )
        qr = qr.copy()
        qr.insert(0, "result", np.where(qr["passed"] == 1, "✓ pass", "✗ fail"))
        st.dataframe(qr.drop(columns=["passed"]), hide_index=True, **STRETCH)
        sql_expander(SQL_QUALITY, (rid,), label="SQL")
    elif has("quality_results"):
        st.info(
            "Table `quality_results` exists but is empty. Checks are stored on the next pipeline run."
        )
    else:
        st.info(
            "Table `quality_results` is not in this database yet. "
            "Quality checks run in the validate task; persisted results appear after the schema migration."
        )

    # Row counts + schema objects
    st.write("")
    chart_heading(
        "What is in the database", f"`{db.DB_PATH.name}`: every table and view from sqlite_master"
    )
    names = tuple(sorted(OBJECTS))
    counts = cached_row_counts(names)
    objs = pd.DataFrame(counts, columns=["name", "rows"])
    objs.insert(1, "type", [OBJECTS.get(n.split(" (")[0], "") for n in objs["name"]])
    objs = objs.sort_values(["type", "name"], ascending=[True, True])
    st.dataframe(objs, hide_index=True, height=35 * (len(objs) + 1) + 3, **STRETCH)
    SQL_LOG.append(("Table and view list", db.SQL_OBJECTS, ()))
    SQL_LOG.append(("Row counts", 'SELECT COUNT(*) FROM "<each table/view above>";', ()))
    sql_expander(db.SQL_OBJECTS, (), label="SQL")


with tab_overview:
    render_overview()
with tab_market:
    render_market()
with tab_coin:
    render_coin()
with tab_cat:
    render_categories()
with tab_pipe:
    render_pipeline()
    st.write("")
    with st.expander(f"Raw SQL: all {len(SQL_LOG)} queries this page ran", expanded=False):
        st.caption(
            "In execution order. `?` placeholders are bound to the parameters listed under each query "
            "(sqlite3 parameter binding, never string formatting of user input)."
        )
        seen = set()
        for label, sql, params in SQL_LOG:
            key = (sql, params)
            if key in seen:
                continue
            seen.add(key)
            st.markdown(f"**{label}**" + (f"  ·  params {params}" if params else ""))
            st.code(sql.strip(), language="sql")
