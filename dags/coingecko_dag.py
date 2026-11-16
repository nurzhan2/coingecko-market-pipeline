import logging
import sys
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import dag , task

sys.path.append(str(Path(__file__).resolve().parent.parent))


log = logging.getLogger(__name__)

default_args = {
    "owner": "nurzhan", 
    "retries" : 2, 
    "retry_delay": timedelta(minutes=5),
}

@dag(
    dag_id = "coingecko_market_pipeline", 
    schedule = "@daily", 
    start_date=pendulum.datetime(2026 , 11 , 26, tz = "UTC"), 
    catchup = False, 
    default_args = default_args,
    tags = ["coingecko" , "selenium" , "sqlite"],
)
def coingecko_pipeline():

    @task(execution_timeout = timedelta(minutes = 10))
    def scrape():
        from src import scraper
        rows = scraper.scrape()
        return str(scraper.save_raw(rows))
    
    @task
    def clean(raw_path):
        from src import cleaner
        return str(cleaner.run(raw_path))

    @task
    def validate(clean_path):
        import pandas as pd
        df = pd.read_csv(clean_path)
        problems = []
        if len( df ) < 200:
            problems.append(f"only {len(df)} rows , need at least 200")
        if df["slug"].duplicated().any():
            problems.append("duplicate slugs")
        if df["rank"].duplicated().any():
            problems.append("duplicate ranks")
        if (df["price"] <= 0).any():
            problems.append("non-positive prices")
        if problems:
            raise ValueError("data quality check failed : " + "; ".join(problems))
        log.info("data quality is ok: %d rows" , len(df))
        return clean_path

    @task
    def load(clean_path):
        from src import loader
        loader.run(clean_path)

    load(validate(clean(scrape())))


coingecko_pipeline()