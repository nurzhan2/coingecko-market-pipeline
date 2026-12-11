"""Selenium scraper for the CoinGecko market table (https://www.coingecko.com/?page=N).

Public API used by the pipeline / Airflow DAG (unchanged):
    scrape(pages=3) -> list[dict]     one dict per coin, all values are strings
    save_raw(rows)  -> Path           data/raw/YYYY-MM-DD.csv

How a page is scraped (see open_url):
    1. driver.get(url)            - "eager" load strategy: we don't wait for images/ads
    2. wait_for_cloudflare()      - wait until the "Just a moment..." check page is gone
    3. wait for the table rows    - the table is rendered by JavaScript, so we poll for it
    4. scroll_to_bottom()         - forces lazily rendered rows/cells to be rendered
    5. wait_for_stable_count()    - wait until the number of rows stops changing
    6. parse every row            - read machine-readable `data-sort` attributes

Robustness:
    * ScraperConfig        - settings with env-var overrides (CG_PAGES, CG_HEADLESS, ...)
    * Browser              - context manager that always quits Chrome, can restart it
    * run_with_retry       - per-page retry with exponential backoff (restarts a dead driver)
    * save_debug           - screenshot + HTML into data/debug/ whenever a page fails
    * ScrapeStats          - summary (pages ok/failed, rows, parse errors, seconds)
"""

import contextlib
import csv
import logging
import os
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

from selenium import webdriver
from selenium.common.exceptions import (
    NoSuchElementException,
    StaleElementReferenceException,
    TimeoutException,
    WebDriverException,
)
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait

from src.config import get_settings

log = logging.getLogger(__name__)

_settings = get_settings()  # central config (src/config.py, CG_* env vars)
BASE_URL = _settings.base_url
DATA_DIR = _settings.data_dir
DEBUG_DIR = _settings.debug_dir
ROW_CSS = "table tbody tr"
ROWS_PER_PAGE = 100
UA = _settings.user_agent

# Column contract of data/raw/YYYY-MM-DD.csv (the cleaner and loader rely on it).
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

# Numeric columns -> index of the <td> in a market-table row.
# We read the td's `data-sort` attribute: the raw number, not the formatted "$1.2B" text.
COLS = {
    "price": 4,
    "change_1h": 5,
    "change_24h": 6,
    "change_7d": 7,
    "change_30d": 8,
    "volume_24h": 9,
    "market_cap": 10,
    "fdv": 11,
}

# Errors that mean "this page attempt failed, try again".
RETRYABLE = (TimeoutException, WebDriverException)
# Errors that mean "this single row is malformed, skip it".
ROW_ERRORS = (
    IndexError,
    NoSuchElementException,
    StaleElementReferenceException,
    AttributeError,
    ValueError,
)


class CloudflareBlocked(TimeoutException):
    """The Cloudflare 'Just a moment...' check page did not go away in time."""


# --------------------------------------------------------------------------- config


def _env_int(name, default):
    value = os.getenv(name)
    return int(value) if value not in (None, "") else default


def _env_float(name, default):
    value = os.getenv(name)
    return float(value) if value not in (None, "") else default


def _env_bool(name, default):
    value = os.getenv(name)
    if value in (None, ""):
        return default
    return value.strip().lower() in ("1", "true", "yes", "on")


@dataclass(frozen=True)
class ScraperConfig:
    """All tunable knobs in one place. Every field can be overridden by an env var."""

    pages: int = 3  # CG_PAGES          market pages to scrape (100 coins each)
    headless: bool = True  # CG_HEADLESS       0/false shows the browser window
    page_load_timeout: int = 30  # CG_PAGE_LOAD_TIMEOUT  seconds for driver.get()
    wait_timeout: int = 30  # CG_WAIT_TIMEOUT   seconds to wait for Cloudflare / rows
    max_retries: int = 3  # attempts per page = CG_MAX_RETRIES (retries) + 1
    backoff_base: float = 5.0  # CG_BACKOFF        first retry delay; doubles each time
    page_delay: float = 2.0  # CG_SLEEP_BETWEEN_PAGES_S  polite pause between pages

    @classmethod
    def from_env(cls):
        """Defaults come from the central Settings (CG_PAGES, CG_HEADLESS, CG_PAGE_TIMEOUT_S,
        CG_SLEEP_BETWEEN_PAGES_S, CG_MAX_RETRIES); the scraper-only knobs below can still be
        tuned with their own env vars."""
        s = get_settings()
        timeout = int(s.page_timeout_s)
        return cls(
            pages=s.pages,
            headless=s.headless,
            page_load_timeout=_env_int("CG_PAGE_LOAD_TIMEOUT", timeout),
            wait_timeout=_env_int("CG_WAIT_TIMEOUT", timeout),
            # Settings.max_retries counts retries; the scraper counts attempts (first try + retries)
            max_retries=s.max_retries + 1,
            backoff_base=_env_float("CG_BACKOFF", cls.backoff_base),
            page_delay=s.sleep_between_pages_s,
        )


# --------------------------------------------------------------------------- stats


@dataclass
class ScrapeStats:
    """Counters collected during one scrape run, logged at the end."""

    pages_ok: int = 0
    pages_failed: int = 0
    rows: int = 0
    parse_errors: int = 0
    started: float = field(default_factory=time.monotonic)

    @property
    def seconds(self):
        return round(time.monotonic() - self.started, 1)

    def summary(self):
        return (
            f"pages ok={self.pages_ok} failed={self.pages_failed} | rows={self.rows} "
            f"| parse errors={self.parse_errors} | {self.seconds}s"
        )


# --------------------------------------------------------------------------- driver


def make_driver(headless=True, page_load_timeout=30):
    """Create a Chrome driver tuned for speed (shared with categories_scraper)."""
    opts = Options()
    opts.page_load_strategy = "eager"  # return at DOMContentLoaded
    opts.add_argument("--disable-dev-shm-usage")  # /dev/shm is tiny in WSL/Docker
    opts.add_argument("--blink-settings=imagesEnabled=false")  # we only need text/attributes
    if headless:
        opts.add_argument("--headless=new")
    opts.add_argument("--window-size=1920,1080")
    opts.add_argument(f"--user-agent={UA}")
    driver = webdriver.Chrome(options=opts)
    driver.set_page_load_timeout(page_load_timeout)
    return driver


class Browser:
    """Context manager around a Chrome driver.

        with Browser(config) as browser:
            browser.driver.get(...)

    Chrome is always closed on exit, even after an exception, so no zombie
    chrome processes pile up on the Airflow worker. restart() replaces a
    crashed driver with a fresh one.
    """

    def __init__(self, config):
        self.config = config
        self.driver = None

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, exc_type, exc, tb):
        self.quit()
        return False  # never swallow exceptions

    def start(self):
        self.driver = make_driver(self.config.headless, self.config.page_load_timeout)

    def quit(self):
        if self.driver is not None:
            with contextlib.suppress(WebDriverException):  # already dead
                self.driver.quit()
            self.driver = None

    def restart(self):
        log.warning("restarting Chrome driver")
        self.quit()
        self.start()

    def is_alive(self):
        try:
            if self.driver is None:
                return False
            self.driver.execute_script("return 1")
            return True
        except (WebDriverException, AttributeError):
            return False


# --------------------------------------------------------------------------- page helpers


def wait_for_cloudflare(driver, timeout):
    """Wait (passively) until Cloudflare's 'Just a moment...' page is replaced by the site."""
    try:
        WebDriverWait(driver, timeout).until(lambda d: d.title and "Just a moment" not in d.title)
    except TimeoutException as e:
        raise CloudflareBlocked(
            f"still on Cloudflare check page after {timeout}s: {driver.current_url}"
        ) from e


def scroll_to_bottom(driver, pause=0.4, max_steps=40):
    """Scroll down one screen at a time until the page height stops growing.

    Dynamic content: modern sites (CoinGecko included) only render or hydrate
    parts of the page when they enter the viewport (lazy loading /
    IntersectionObserver). A headless browser never scrolls on its own, so
    rows far below the fold can be missing or half-filled. Scrolling step by
    step - not one jump to the end - gives every section a moment inside the
    viewport. When the height stops changing, nothing more is being loaded.
    """
    last_height = driver.execute_script("return document.body.scrollHeight")
    position = 0
    for _ in range(max_steps):
        position += driver.execute_script("return window.innerHeight")
        driver.execute_script("window.scrollTo(0, arguments[0]);", position)
        time.sleep(pause)
        height = driver.execute_script("return document.body.scrollHeight")
        if position >= height and height == last_height:
            break
        last_height = height
    driver.execute_script("window.scrollTo(0, 0);")


def wait_for_stable_count(driver, css, timeout=10, interval=0.5, checks=3):
    """Wait until the number of elements matching `css` is the same `checks` times in a row.

    A JS-rendered table grows in batches; parsing while it is still growing
    would silently lose rows. Returns the final count.
    """
    deadline = time.monotonic() + timeout
    previous, same = -1, 0
    count = 0
    while time.monotonic() < deadline:
        count = len(driver.find_elements(By.CSS_SELECTOR, css))
        same = same + 1 if count == previous else 0
        if same >= checks - 1 and count > 0:
            break
        previous = count
        time.sleep(interval)
    return count


def open_url(driver, url, row_css=ROW_CSS, min_rows=1, timeout=30):
    """Generic 'open a JS-rendered table page' helper (reused by categories_scraper).

    Returns the list of row WebElements once the table is fully rendered.
    Raises CloudflareBlocked / TimeoutException so the caller can retry.
    """
    try:
        driver.get(url)
    except TimeoutException:
        # With the eager strategy this is rare; the DOM is often usable anyway.
        log.warning("%s: page load timeout, checking what loaded", url)

    wait_for_cloudflare(driver, timeout)

    # Explicit wait: poll the DOM until JavaScript has rendered enough rows.
    WebDriverWait(driver, timeout).until(
        lambda d: len(d.find_elements(By.CSS_SELECTOR, row_css)) >= min_rows
    )
    scroll_to_bottom(driver)
    count = wait_for_stable_count(driver, row_css)
    log.info("%s: %d rows rendered", url, count)
    return driver.find_elements(By.CSS_SELECTOR, row_css)


def open_page(driver, page, timeout=30):
    """Open market page `page` and return its 100 row elements."""
    return open_url(driver, BASE_URL.format(page), ROW_CSS, min_rows=ROWS_PER_PAGE, timeout=timeout)


def save_debug(driver, label):
    """Save a screenshot and the page HTML to data/debug/ to investigate a failure later."""
    if driver is None:
        return None
    DEBUG_DIR.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S")
    base = DEBUG_DIR / f"{label}_{stamp}"
    try:
        driver.save_screenshot(str(base.with_suffix(".png")))
        base.with_suffix(".html").write_text(driver.page_source, encoding="utf-8")
        log.info("debug artefacts saved: %s.png / .html", base)
    except WebDriverException as e:  # the driver itself may be dead
        log.warning("could not save debug artefacts for %s: %s", label, e.__class__.__name__)
    return base


def run_with_retry(browser, action, label, config):
    """Run `action(driver)`; on failure save debug files, back off and try again.

    Delays grow exponentially: backoff_base * 2**(attempt-1) -> 5s, 10s, 20s ...
    If Chrome crashed, a fresh driver is started before the next attempt.
    The last error is re-raised when all attempts fail.
    """
    for attempt in range(1, config.max_retries + 1):
        try:
            return action(browser.driver)
        except RETRYABLE as e:
            log.warning(
                "%s: attempt %d/%d failed: %s",
                label,
                attempt,
                config.max_retries,
                e.__class__.__name__ + (f" ({e.msg})" if getattr(e, "msg", None) else ""),
            )
            save_debug(browser.driver, f"{label}_attempt{attempt}")
            if attempt == config.max_retries:
                raise
            delay = config.backoff_base * 2 ** (attempt - 1)
            log.info("%s: retrying in %.0fs", label, delay)
            time.sleep(delay)
            if not browser.is_alive():
                browser.restart()


def cell_value(td):
    """Prefer the machine-readable data-sort attribute; fall back to visible text."""
    value = td.get_attribute("data-sort")
    if value is None or value == "":
        value = (td.get_attribute("textContent") or "").strip()
    return value


def slug_from_href(href):
    """'https://www.coingecko.com/en/coins/bitcoin/' -> 'bitcoin'."""
    return href.split("?")[0].rstrip("/").split("/")[-1] if href else ""


# --------------------------------------------------------------------------- market table


def parse_row(tr):
    """One <tr> of the market table -> dict of strings (raises on a malformed row)."""
    tds = tr.find_elements(By.TAG_NAME, "td")
    coin = tds[2]
    parts = [p.strip() for p in coin.get_attribute("textContent").split("\n") if p.strip()]
    href = coin.find_element(By.TAG_NAME, "a").get_attribute("href")

    row = {
        "rank": tds[1].get_attribute("textContent").strip(),
        "name": parts[0],
        "symbol": parts[-1],
        "slug": slug_from_href(href),
    }
    for key, i in COLS.items():
        row[key] = tds[i].get_attribute("data-sort")
    return row


def parse_rows(trs, parse_fn, stats, label):
    """Parse every row with `parse_fn`; a broken row is logged and skipped, not fatal."""
    rows = []
    for i, tr in enumerate(trs, start=1):
        try:
            rows.append(parse_fn(tr))
        except ROW_ERRORS as e:
            stats.parse_errors += 1
            log.warning("%s row %d skipped: %s: %s", label, i, e.__class__.__name__, str(e)[:120])
    return rows


def scrape(pages=None, config=None):
    """Scrape `pages` market pages (default: CG_PAGES or 3) and return the rows.

    A page that still fails after all retries is skipped (logged + counted);
    if no rows at all were collected a RuntimeError is raised so Airflow
    marks the task as failed and retries it.
    """
    config = config or ScraperConfig.from_env()
    pages = pages or config.pages
    stats = ScrapeStats()
    scraped_at = datetime.now(UTC).isoformat(timespec="seconds")
    result = []

    with Browser(config) as browser:
        for page in range(1, pages + 1):
            label = f"market_page{page}"

            def fetch(driver, page=page):
                return open_page(driver, page, timeout=config.wait_timeout)

            try:
                trs = run_with_retry(browser, fetch, label, config)
            except RETRYABLE as e:
                stats.pages_failed += 1
                log.error(
                    "%s: giving up after %d attempts (%s)",
                    label,
                    config.max_retries,
                    e.__class__.__name__,
                )
                continue

            rows = parse_rows(trs, parse_row, stats, label)
            for row in rows:
                row["scraped_at"] = scraped_at
            result.extend(rows)
            stats.pages_ok += 1
            log.info("%s: parsed %d rows", label, len(rows))
            if page < pages:
                time.sleep(config.page_delay)  # be polite to the server

    stats.rows = len(result)
    log.info("Scraped %d rows from %d pages", len(result), pages)
    log.info("ScrapeStats: %s", stats.summary())
    if not result:
        raise RuntimeError(f"scrape produced no rows ({stats.summary()})")
    return result


# --------------------------------------------------------------------------- output


def write_csv(rows, path, columns):
    """Write rows to `path` with a fixed column order (missing keys -> empty cell)."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore", restval="")
        writer.writeheader()
        writer.writerows(rows)
    log.info("saved %d rows to %s", len(rows), path)
    return path


def save_raw(rows):
    """Write the market rows to data/raw/YYYY-MM-DD.csv (UTC date)."""
    if not rows:
        raise ValueError("save_raw: no rows to save")
    path = DATA_DIR / "raw" / f"{datetime.now(UTC):%Y-%m-%d}.csv"
    return write_csv(rows, path, RAW_COLUMNS)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    save_raw(scrape())
