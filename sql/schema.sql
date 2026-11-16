CREATE TABLE IF NOT EXISTS coins(
    id      INTEGER PRIMARY KEY , 
    slug    TEXT NOT NULL UNIQUE , 
    name    TEXT NOT NULL, 
    symbol  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS market_snapshots(
    coin_id         INTEGER NOT NULL REFERENCES coins(id), 
    snapshot_date   TEXT NOT NULL, 
    scraped_at      TEXT NOT NULL, 
    rank            INTEGER NOT NULL CHECK(rank > 0),
    price           REAL NOT NULL CHECK(price > 0),
    change_1h       REAL,
    change_24h      REAL,
    change_7d       REAL,
    change_30d      REAL,
    volume_24h      REAL,
    market_cap      REAL,
    fdv             REAL,
    PRIMARY KEY (coin_id, snapshot_date) --основа идемпотентности
);

CREATE INDEX IF NOT EXISTS idx_shapshot_date ON market_snapshots (snapshot_date)

