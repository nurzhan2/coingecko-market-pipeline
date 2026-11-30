from datetime import date

import pandas as pd
import pytest

from src import cleaner
from tests.conftest import raw_row


def test_whitespace_is_normalized(make_raw):
    df = cleaner.clean(
        make_raw(
            [
                raw_row(1, "  Bitcoin  ", name="  Bit \t  coin\n ", symbol="  btc "),
            ]
        )
    )
    assert df.loc[0, "name"] == "Bit coin"
    assert df.loc[0, "symbol"] == "BTC"
    assert df.loc[0, "slug"] == "bitcoin"


def test_symbol_upper_and_slug_lower(make_raw):
    df = cleaner.clean(make_raw([raw_row(1, "Wrapped-BTC", symbol="wBtc")]))
    assert df.loc[0, "symbol"] == "WBTC"
    assert df.loc[0, "slug"] == "wrapped-btc"


@pytest.mark.parametrize("junk", ["", "-", "n/a", "  "])
def test_junk_numbers_become_nan(make_raw, junk):
    df = cleaner.clean(
        make_raw(
            [
                raw_row(1, "bitcoin", change_1h=junk, volume_24h=junk, market_cap=junk, fdv=junk),
            ]
        )
    )
    assert len(df) == 1
    for col in ("change_1h", "volume_24h", "market_cap", "fdv"):
        assert pd.isna(df.loc[0, col]), col
    assert df.loc[0, "change_24h"] == pytest.approx(1.2)
    assert pd.api.types.is_float_dtype(df["market_cap"])


def test_numeric_columns_are_cast(make_raw):
    df = cleaner.clean(make_raw([raw_row(7, "eth", price="1684.85", market_cap="2.05e11")]))
    assert df.loc[0, "price"] == pytest.approx(1684.85)
    assert df.loc[0, "market_cap"] == pytest.approx(2.05e11)
    assert df.loc[0, "rank"] == 7
    assert str(df["rank"].dtype) == "Int64"


@pytest.mark.parametrize("price", ["0", "-1.5", "", "-"])
def test_drops_non_positive_or_missing_price(make_raw, price):
    df = cleaner.clean(make_raw([raw_row(1, "good"), raw_row(2, "bad", price=price)]))
    assert df["slug"].tolist() == ["good"]


def test_drops_missing_rank(make_raw):
    df = cleaner.clean(make_raw([raw_row(1, "good"), raw_row("-", "norank")]))
    assert df["slug"].tolist() == ["good"]


def test_drops_missing_slug(make_raw):
    rows = [raw_row(1, "good"), raw_row(2, "placeholder")]
    rows[1]["slug"] = None
    df = cleaner.clean(make_raw(rows))
    assert df["slug"].tolist() == ["good"]


def test_dedup_by_slug_keeps_best_rank(make_raw):
    df = cleaner.clean(
        make_raw(
            [
                raw_row(5, "tether", price="0.99"),
                raw_row(3, "tether", price="1.00"),
                raw_row(4, " TETHER ", price="1.01"),
                raw_row(1, "bitcoin"),
            ]
        )
    )
    assert df["slug"].tolist() == ["bitcoin", "tether"]
    row = df.set_index("slug").loc["tether"]
    assert row["rank"] == 3
    assert row["price"] == pytest.approx(1.00)


def test_result_sorted_by_rank_and_index_reset(make_raw):
    df = cleaner.clean(make_raw([raw_row(3, "c"), raw_row(1, "a"), raw_row(2, "b")]))
    assert df["rank"].tolist() == [1, 2, 3]
    assert df.index.tolist() == [0, 1, 2]


def test_snapshot_date_derived_from_scraped_at_in_utc(make_raw):
    df = cleaner.clean(
        make_raw(
            [
                raw_row(1, "a", scraped_at="2026-11-26T16:34:14+00:00"),
                # 22:30 in New York is already the next day in UTC
                raw_row(2, "b", scraped_at="2026-11-26T22:30:00-05:00"),
            ]
        )
    )
    assert df.loc[0, "snapshot_date"] == date(2026, 11, 26)
    assert df.loc[1, "snapshot_date"] == date(2026, 11, 27)
    assert str(df["scraped_at"].dt.tz) == "UTC"


def test_clean_does_not_mutate_input(make_raw):
    raw = make_raw([raw_row(1, " a ")])
    before = raw.copy()
    cleaner.clean(raw)
    pd.testing.assert_frame_equal(raw, before)


def test_run_writes_clean_csv(tmp_path, monkeypatch, make_raw):
    monkeypatch.setattr(cleaner, "DATA_DIR", tmp_path)
    raw_path = tmp_path / "raw" / "2026-11-26.csv"
    raw_path.parent.mkdir()
    make_raw([raw_row(1, "a"), raw_row(2, "b", price="0")]).to_csv(raw_path, index=False)

    out = cleaner.run(raw_path)

    assert out == tmp_path / "clean" / "2026-11-26.csv"
    df = pd.read_csv(out)
    assert df["slug"].tolist() == ["a"]
    assert "snapshot_date" in df.columns


def test_real_raw_file_cleans_to_300_rows(real_raw_path):
    df = cleaner.clean(pd.read_csv(real_raw_path))
    assert len(df) == 300
    assert df["slug"].is_unique
    assert (df["price"] > 0).all()
