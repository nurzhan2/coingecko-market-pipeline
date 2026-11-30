"""Second Selenium scraper: CoinGecko categories (https://www.coingecko.com/en/categories).

Output: data/raw/categories_YYYY-MM-DD.csv with the column contract CATEGORY_COLUMNS
(another step loads it into SQLite, so the header must never change).

Differences from the market-table scraper:
    * the column layout is detected from the table header (<th> text) instead of
      hard-coded td indexes, so a new/removed column does not shift every value;
    * the number of pages is not known up front: we follow ?page=N until a page
      brings no new categories (or CG_CAT_MAX_PAGES is reached);
    * the category slug comes from the link href, top coins from the coin links
      shown in the row.

Run:  python -m src.categories_scraper
"""

import logging
import re
import time
from datetime import UTC, datetime

from selenium.webdriver.common.by import By

from src.scraper import (
    DATA_DIR,
    RETRYABLE,
    Browser,
    ScraperConfig,
    ScrapeStats,
    _env_int,
    cell_value,
    open_url,
    parse_rows,
    run_with_retry,
    slug_from_href,
    write_csv,
)

log = logging.getLogger(__name__)

CATEGORIES_URL = "https://www.coingecko.com/en/categories?page={}"
ROW_CSS = "table tbody tr"
HEADER_CSS = "table thead th"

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

# Fallback td positions, used only if the header cannot be read.
DEFAULT_LAYOUT = {
    "rank": 1,
    "name": 2,
    "top_coins": 3,
    "change_1h": 4,
    "change_24h": 5,
    "change_7d": 6,
    "market_cap": 7,
    "volume_24h": 8,
    "num_coins": 9,
}


def header_to_field(text):
    """Map a header label ('24h Volume', 'Top Gainers', '#', ...) to a contract column."""
    t = re.sub(r"\s+", " ", text or "").strip().lower()
    if not t:
        return None
    if t in {"#", "rank"}:
        return "rank"
    if "category" in t or t == "name":
        return "name"
    if "top" in t or "gainer" in t:  # 'Top Gainers' / 'Top Coins'
        return "top_coins"
    if "volume" in t:  # check before '24h'
        return "volume_24h"
    if "chart" in t or "last 7 days" in t:  # sparkline column, not a number
        return None
    if "market cap" in t:
        return "market_cap"
    if "1h" in t:
        return "change_1h"
    if "24h" in t:
        return "change_24h"
    if "7d" in t:
        return "change_7d"
    if "coins" in t or "num" in t:  # 'Num. Coins', '# of Coins'
        return "num_coins"
    return None


def detect_layout(driver):
    """Build {field: td index} from the table header; fall back to DEFAULT_LAYOUT."""
    headers = [
        th.get_attribute("textContent") for th in driver.find_elements(By.CSS_SELECTOR, HEADER_CSS)
    ]
    layout = {}
    for i, text in enumerate(headers):
        field = header_to_field(text)
        if field and field not in layout:  # first match wins
            layout[field] = i
    if "name" not in layout:
        log.warning("could not read the categories header %s, using default layout", headers)
        return dict(DEFAULT_LAYOUT)
    log.info("categories layout from header: %s", layout)
    return layout


def parse_category_row(tr, layout):
    """One <tr> of the categories table -> dict of strings (raises on a malformed row)."""
    tds = tr.find_elements(By.TAG_NAME, "td")

    # Slug + name come from the link to /categories/<slug>, wherever it sits.
    link = tr.find_element(By.CSS_SELECTOR, "a[href*='/categories/']")
    slug = slug_from_href(link.get_attribute("href"))
    name = (link.get_attribute("textContent") or "").strip()
    if not slug or not name:
        raise ValueError("row without category link/name")

    row = {"name": re.sub(r"\s+", " ", name), "slug": slug}

    for field in (
        "rank",
        "change_1h",
        "change_24h",
        "change_7d",
        "market_cap",
        "volume_24h",
        "num_coins",
    ):
        i = layout.get(field)
        row[field] = cell_value(tds[i]) if i is not None and i < len(tds) else ""

    # Top coins: the row shows small coin icons linking to /coins/<slug>.
    i = layout.get("top_coins")
    scope = tds[i] if i is not None and i < len(tds) else tr
    coins = []
    for a in scope.find_elements(By.CSS_SELECTOR, "a[href*='/coins/']"):
        coin = slug_from_href(a.get_attribute("href"))
        if coin and coin not in coins:
            coins.append(coin)
    row["top_coins"] = "|".join(coins)
    return row


def scrape_categories(config=None, max_pages=None):
    """Scrape all category pages; returns a list of dicts with CATEGORY_COLUMNS keys."""
    config = config or ScraperConfig.from_env()
    max_pages = max_pages or _env_int("CG_CAT_MAX_PAGES", 10)
    stats = ScrapeStats()
    scraped_at = datetime.now(UTC).isoformat(timespec="seconds")
    result, seen = [], set()

    with Browser(config) as browser:
        for page in range(1, max_pages + 1):
            label = f"categories_page{page}"

            def fetch(driver, page=page):
                trs = open_url(
                    driver,
                    CATEGORIES_URL.format(page),
                    ROW_CSS,
                    min_rows=1,
                    timeout=config.wait_timeout,
                )
                return trs, detect_layout(driver)

            try:
                trs, layout = run_with_retry(browser, fetch, label, config)
            except RETRYABLE as e:
                stats.pages_failed += 1
                log.error(
                    "%s: giving up after %d attempts (%s)",
                    label,
                    config.max_retries,
                    e.__class__.__name__,
                )
                break  # later pages depend on this one existing

            rows = parse_rows(
                trs, lambda tr, layout=layout: parse_category_row(tr, layout), stats, label
            )
            new = [r for r in rows if r["slug"] not in seen]
            stats.pages_ok += 1
            log.info("%s: parsed %d rows, %d new categories", label, len(rows), len(new))
            if not new:
                break  # past the last page (site repeats the last page or shows an empty table)
            for r in new:
                r["scraped_at"] = scraped_at
                seen.add(r["slug"])
            result.extend(new)
            time.sleep(config.page_delay)

    stats.rows = len(result)
    log.info("ScrapeStats (categories): %s", stats.summary())
    if not result:
        raise RuntimeError(f"categories scrape produced no rows ({stats.summary()})")
    return result


def save_categories(rows):
    """Write rows to data/raw/categories_YYYY-MM-DD.csv (UTC date)."""
    path = DATA_DIR / "raw" / f"categories_{datetime.now(UTC):%Y-%m-%d}.csv"
    return write_csv(rows, path, CATEGORY_COLUMNS)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    save_categories(scrape_categories())
