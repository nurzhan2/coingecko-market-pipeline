import logging
from pathlib import Path

from selenium.common.exceptions import TimeoutException
from selenium import webdriver
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait

import time
import csv
from datetime import datetime , timezone

log = logging.getLogger(__name__)

BASE_URL = "https://www.coingecko.com/?page={}"
DATA_DIR = Path(__file__).resolve().parent.parent / "data"
ROW_CSS = "table tbody tr"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/156.0.0.0 Safari/537.36"

COLS = {
    "price" : 4, 
    "change_1h": 5, 
    "change_24h" : 6, 
    "change_7d" : 7, 
    "change_30d" : 8, 
    "volume_24h" :9, 
    "market_cap" :10, 
    "fdv" : 11,
}

def make_driver(headless = True):
    opts = Options()
    opts.page_load_strategy = "eager"
    opts.add_argument("--disable-dev-shm-usage")
    opts.add_argument("--blink-settings=imagesEnabled=false")
    
    if headless :
        opts.add_argument("--headless=new")
    opts.add_argument("--window-size=1920,1080")
    opts.add_argument(f"--user-agent={UA}")
    driver = webdriver.Chrome(options=opts)
    driver.set_page_load_timeout(30)
    return driver



def open_page(driver , page):
    try: 
        driver.get(BASE_URL.format(page))
    except TimeoutException:
        log.warning("page: %d , load timeout, checking what loaded" , page)
    wait = WebDriverWait(driver, 30)
    wait.until(lambda d : "Just a moment"  not in d.title)
    wait.until(lambda d : len(d.find_elements(By.CSS_SELECTOR , ROW_CSS)) >= 100)
    rows = driver.find_elements(By.CSS_SELECTOR , ROW_CSS)
    log.info("Page: %d , rows: %d" , page , len(rows) )
    return rows


def parse_row(tr) :
    tds = tr.find_elements(By.TAG_NAME, "td")
    coin = tds[2]
    parts = [p.strip() for p in coin.get_attribute("textContent").split("\n") if p.strip()]
    href = coin.find_element(By.TAG_NAME , "a").get_attribute("href")

    row = {
        "rank" : tds[1].get_attribute("textContent").strip(), 
        "name" : parts[0], 
        "symbol" : parts[-1], 
        "slug" : href.rstrip("/").split("/")[-1],
    }

    for key, i in COLS.items():
        row[key] = tds[i].get_attribute("data-sort")
    return row


def scrape(pages = 3):
    driver = make_driver()
    scraped_at = datetime.now(timezone.utc).isoformat(timespec = "seconds")
    result = []

    try:
        for page in range(1 , pages+1):
            for tr in open_page(driver , page):
                row = parse_row(tr)
                row["scraped_at"] = scraped_at
                result.append(row)
            time.sleep(2)
    finally: 
        driver.quit()
    log.info("Scradep %d rows from %d pages" , len(result) , pages)
    return result


def save_raw(rows):
    path = DATA_DIR / "raw" / f"{datetime.now(timezone.utc):%Y-%m-%d}.csv"
    path.parent.mkdir(parents=True , exist_ok=True)
    with open(path , "w" , newline="" , encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames= rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    log.info("saved %d rows to %s" , len(rows) , path)
    return path

# if __name__ == "__main__" : 
#     logging.basicConfig(level=logging.INFO , format = "%(asctime)s %(levelname)s %(message)s")
#     driver = make_driver()
#     try:
#         rows = open_page(driver , 1)

#         for tr in rows[:3]:
#             log.info("%s" , parse_row(tr))
#         log.info("title %s" , driver.title)
#         log.info("webdriver: %s" , driver.execute_script("return navigator.userAgent"))
#     finally:
#         driver.quit()

if __name__ == "__main__":
    logging.basicConfig(level= logging.INFO , format = "%(asctime)s %(levelname)s %(message)s ")
    save_raw(scrape())



