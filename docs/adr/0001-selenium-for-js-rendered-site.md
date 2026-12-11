# ADR-0001: Selenium (headless Chrome) for the JS-rendered CoinGecko site

- **Status:** Accepted
- **Date:** 2026-11-26
- **Implemented in:** `src/scraper.py` (commits `79d5f9d`, `6e431d2`); hardened on 2026-12-10 (retries, scrolling, debug dumps)

## Context

We need a daily snapshot of the top 300 coins (rank, name, symbol, slug, price, 1h/24h/7d/30d change, 24h volume, market cap, FDV) from `https://www.coingecko.com/?page=N`. The course project requires scraping a site with dynamic content.

- The market table is filled in by JavaScript. A plain HTTP GET returns either a Cloudflare challenge page ("Just a moment…") or markup without the final data.
- Displayed values are formatted and rounded (`$1.22T`, `4.2%`). Parsing them back loses precision and depends on the locale.
- Each `<td>` carries a `data-sort` attribute with the raw numeric value. That attribute is used for client-side sorting and stays the same even when the visual formatting changes.

## Decision

Use Selenium 4 with headless Chrome:

- `Options`: `--headless=new`, `--window-size=1920,1080`, a desktop user agent, `page_load_strategy="eager"` (do not wait for ads and images), `--blink-settings=imagesEnabled=false` and `--disable-dev-shm-usage` (lower memory use; Chrome does not crash on a small `/dev/shm` in WSL or containers).
- `set_page_load_timeout(30)`. A `TimeoutException` from `driver.get` is logged and the scraper carries on, because with the eager strategy the table is often already there.
- **Explicit waits, not `sleep`:** `WebDriverWait(driver, 30)` until (1) the title no longer contains "Just a moment" (Cloudflare passed) and (2) at least 100 `table tbody tr` rows exist.
- Read numbers from `td.get_attribute("data-sort")` (columns 4–11). Read rank and name/symbol from `textContent`. Take the slug from the coin link `href` (`/en/coins/<slug>`). The slug is the stable natural key.
- Pages 1..3 run sequentially in one browser session, with a 2 s pause between pages (politeness) and `driver.quit()` in `finally`.
- Output goes unchanged to `data/raw/<UTC date>.csv`, with all values kept as strings. Typing happens in the cleaner.

## Consequences

- (+) Works on a page that only exists after JavaScript runs, and passes the Cloudflare JS check the same way a normal browser does.
- (+) `data-sort` gives full-precision floats with no locale parsing.
- (+) Raw CSVs make every day replayable without scraping again.
- (−) Heavy: needs Chrome plus chromedriver on the worker, about 10–30 s per page, and a 20-minute `execution_timeout` on the Airflow task (raised from 10 minutes on 2026-12-11 so it exceeds the scraper's own retry budget).
- (−) Brittle against DOM changes. Column positions are hard-coded in `COLS`, and the quality gate (≥ 200 rows, unique ranks) is the safety net that detects a silent layout change.
- (−) Cloudflare could start serving an interactive challenge. That is out of scope: we do not bypass CAPTCHAs, and the run fails visibly.
- 2026-12-10 hardening (same decision, more robust execution):
  - a `Browser` context manager that always quits Chrome and can restart a dead driver;
  - `run_with_retry`: per-page retries with exponential backoff (first try + `CG_MAX_RETRIES=3` retries = 4 attempts, 5 s → 10 s → 20 s);
  - `scroll_to_bottom`, which scrolls one viewport at a time so lazily rendered rows hydrate;
  - `wait_for_stable_count`, which waits until the row count is unchanged 3 polls in a row;
  - `save_debug`, which writes a screenshot and the HTML to `data/debug/` on every failed attempt;
  - per-row parse errors are skipped and counted (`ScrapeStats`) instead of failing the page;
  - a page that fails all attempts is skipped; zero rows in total raises `RuntimeError`.

  Airflow `retries=2` is the outer retry layer.
- The same helpers (`open_url`, `Browser`, `run_with_retry`) back `src/categories_scraper.py`. That scraper detects its column layout from the `<th>` text instead of fixed indexes. Cloudflare blocks `/en/categories` in headless Chrome, so it does not produce data today and is not part of the DAG.

## Alternatives considered

| Option | Why not |
|---|---|
| `requests` + BeautifulSoup | gets the Cloudflare challenge or an empty table; no JS execution |
| CoinGecko public API (`/coins/markets`) | the simplest and most robust source, but the course task is web scraping of dynamic content; it is the production recommendation (see architecture §7) |
| Playwright | technically equivalent (auto-wait, faster). Selenium was chosen because it is the course tool and the WebDriver standard |
| Calling the site's internal XHR endpoints | undocumented, can change without notice, and the same Cloudflare protection applies |
| Parsing the formatted text | loses precision (`$1.22T`) and depends on the locale |
