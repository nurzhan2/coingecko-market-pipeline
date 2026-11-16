import logging
import sys
from pathlib import Path

import pandas as pd 

log = logging.getLogger(__name__)
DATA_DIR = Path(__file__).resolve().parent.parent / "data"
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

    df["name"] = df["name"].str.strip().str.replace(r"\s+" , " " , regex = True)
    df["symbol"] = df["symbol"].str.strip().str.upper()
    df["slug"] = df["slug"].str.strip().str.lower()

    for col in NUM_COLS :
        df[col] = pd.to_numeric(df[col] , errors="coerce")
    df["rank"] = pd.to_numeric(df["rank"] , errors="coerce").astype("Int64")
    df["scraped_at"] = pd.to_datetime(df["scraped_at"] , utc=True)
    df["snapshot_date"] = df["scraped_at"].dt.date

    before = len(df)

    df = df.dropna(subset = ["slug" , "price", "rank"])
    df = df[df["price"]>0]
    df = df.sort_values("rank").drop_duplicates(subset = "slug" , keep = "first")
    log.info("dropped %d rows (missing key fields , bad price or duplicates)" , before - len(df))

    return df.reset_index(drop = True)

def run(raw_path):
    raw_path = Path(raw_path)
    df = clean(pd.read_csv(raw_path))
    out = DATA_DIR / "clean" / raw_path.name
    out.parent.mkdir(parents=True , exist_ok=True)
    df.to_csv(out , index = False)
    log.info("cleaned %d rows -> %s" , len(df) , out)
    return out

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO , format="%(asctime)s %(levelname)s %(message)s")
    run(sys.argv[1])