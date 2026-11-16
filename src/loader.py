import logging 
import sqlite3
import sys
from pathlib import Path

import pandas as pd

log = logging.getLogger(__name__)

ROOT =  Path(__file__).resolve().parent.parent
DB_PATH = ROOT / "data" / "output.db"
SCHEMA = ROOT / "sql" / "schema.sql"
SNAP_COLS = [
    "rank", 
    "price", 
    "change_1h", 
    "change_24h", 
    "change_7d", 
    "change_30d", 
    "volume_24h", 
    "market_cap", 
    "fdv",
]


def load(df, conn ):
    df = df.astype(object).where(df.notna(), None)
    coins = df[["slug", "name" , "symbol"]].values.tolist()
    snaps = df[["slug" , "snapshot_date" , "scraped_at" , *SNAP_COLS]].values.tolist()

    with conn:
        conn.executemany(
            "INSERT INTO coins (slug, name, symbol) VALUES (? , ? , ?) "
            "ON CONFLICT(slug) DO UPDATE SET name = excluded.name , symbol = excluded.symbol", 
            coins, 
        )
        conn.executemany(
            "INSERT OR REPLACE INTO market_snapshots "
            "(coin_id , snapshot_date , scraped_at , rank, price, change_1h, change_24h, "
            "change_7d, change_30d , volume_24h, market_cap, fdv) "
            "VALUES ((SELECT id FROM coins WHERE slug = ?) , ?,?,?,?,?,?,?,?,?,?,?)" , 
            snaps, 
        )

def run(clean_path , db_path = DB_PATH):
    df = pd.read_csv(clean_path)
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("PRAGMA foreign_keys = ON")
        conn.executescript(SCHEMA.read_text())
        load(df , conn)
        total = conn.execute("SELECT COUNT(*) FROM market_snapshots").fetchone()[0]
        log.info("loaded %d rows, market_snapshots total: %d " , len(df) , total)
    finally:
        conn.close()

if __name__ == "__main__":
    logging.basicConfig(level= logging.INFO , format = "%(asctime)s %(levelname)s %(message)s")
    run(sys.argv[1])
