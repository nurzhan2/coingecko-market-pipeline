import pandas as pd
import pytest

from src import cleaner, loader
from tests.conftest import raw_row


def as_loaded(df, tmp_path):
    """Round-trip through CSV exactly like loader.run does."""
    path = tmp_path / "clean.csv"
    df.to_csv(path, index=False)
    return pd.read_csv(path)


def counts(conn):
    coins = conn.execute("SELECT COUNT(*) FROM coins").fetchone()[0]
    snaps = conn.execute("SELECT COUNT(*) FROM market_snapshots").fetchone()[0]
    return coins, snaps


def test_load_inserts_rows(db, make_clean):
    loader.load(make_clean(10), db)
    assert counts(db) == (10, 10)
    row = db.execute(
        "SELECT c.slug, c.name, c.symbol, s.rank, s.price, s.snapshot_date "
        "FROM market_snapshots s JOIN coins c ON c.id = s.coin_id WHERE s.rank = 1"
    ).fetchone()
    assert row == ("coin-1", "Coin 1", "C1", 1, 1.0, "2026-11-26")


def test_load_is_idempotent(db, make_clean):
    df = make_clean(25)
    loader.load(df, db)
    loader.load(df, db)
    assert counts(db) == (25, 25)


def test_rescrape_same_day_replaces_the_day(db, make_clean):
    """A second scrape of the same day with a different top-N keeps only the new set."""
    first = make_clean(5)
    second = make_clean(6).iloc[1:]  # coin #1 dropped out, coin #6 came in
    loader.load(first, db, replace_day=True)
    loader.load(second, db, replace_day=True)
    slugs = {
        r[0]
        for r in db.execute(
            "SELECT c.slug FROM market_snapshots s JOIN coins c ON c.id = s.coin_id"
        )
    }
    assert slugs == set(second["slug"])
    assert counts(db) == (6, 5)  # the coin stays in `coins`, only its snapshot row goes


def test_default_load_keeps_other_rows_of_the_day(db, make_clean):
    """Micro-batches (Kafka consumer) must not delete each other's rows."""
    rows = make_clean(6)
    loader.load(rows.iloc[:3], db)
    loader.load(rows.iloc[3:], db)
    assert counts(db) == (6, 6)


def test_new_snapshot_date_adds_rows(db, make_clean):
    day1 = make_clean(5)
    day2 = day1.assign(snapshot_date="2026-11-27", scraped_at="2026-11-27 16:00:00+00:00")
    loader.load(day1, db)
    loader.load(day2, db)
    assert counts(db) == (5, 10)


def test_upsert_updates_coin_name_and_snapshot_values(db, make_clean):
    df = make_clean(3)
    loader.load(df, db)

    df2 = df.copy()
    df2.loc[0, "name"] = "Coin One Renamed"
    df2.loc[0, "symbol"] = "C1R"
    df2.loc[0, "price"] = 99.5
    loader.load(df2, db)

    assert counts(db) == (3, 3)
    assert db.execute("SELECT name, symbol FROM coins WHERE slug = 'coin-1'").fetchone() == (
        "Coin One Renamed",
        "C1R",
    )
    coin_id = db.execute("SELECT id FROM coins WHERE slug = 'coin-1'").fetchone()[0]
    assert db.execute(
        "SELECT price FROM market_snapshots WHERE coin_id = ?", (coin_id,)
    ).fetchone()[0] == pytest.approx(99.5)


def test_upsert_keeps_coin_id_stable(db, make_clean):
    df = make_clean(3)
    loader.load(df, db)
    ids_before = dict(db.execute("SELECT slug, id FROM coins").fetchall())
    loader.load(df.assign(name="x"), db)
    assert dict(db.execute("SELECT slug, id FROM coins").fetchall()) == ids_before


def test_nan_values_stored_as_null(db, make_clean, tmp_path):
    df = make_clean(3)
    df.loc[1, ["market_cap", "fdv", "change_1h", "volume_24h"]] = float("nan")
    loader.load(as_loaded(df, tmp_path), db)
    row = db.execute(
        "SELECT s.market_cap, s.fdv, s.change_1h, s.volume_24h, s.price "
        "FROM market_snapshots s JOIN coins c ON c.id = s.coin_id WHERE c.slug = 'coin-2'"
    ).fetchone()
    assert row[:4] == (None, None, None, None)
    assert row[4] == pytest.approx(2.0)


def test_cleaned_raw_data_loads_with_nulls(db, make_raw, tmp_path):
    raw = make_raw([raw_row(1, "a"), raw_row(2, "b", market_cap="-", fdv="")])
    df = as_loaded(cleaner.clean(raw), tmp_path)
    loader.load(df, db)
    assert counts(db) == (2, 2)
    assert db.execute("SELECT market_cap, fdv FROM market_snapshots WHERE rank = 2").fetchone() == (
        None,
        None,
    )


def test_schema_rejects_non_positive_price(db, make_clean):
    import sqlite3

    df = make_clean(2)
    df.loc[0, "price"] = 0.0
    with pytest.raises(sqlite3.IntegrityError):
        loader.load(df, db)
    assert counts(db) == (0, 0)  # whole batch rolled back


def test_run_on_real_clean_csv_is_idempotent(real_clean_path, tmp_path):
    db_path = tmp_path / "out.db"
    loader.run(real_clean_path, db_path)
    loader.run(real_clean_path, db_path)

    import sqlite3

    conn = sqlite3.connect(db_path)
    try:
        n = len(pd.read_csv(real_clean_path))
        assert counts(conn) == (n, n)
    finally:
        conn.close()
