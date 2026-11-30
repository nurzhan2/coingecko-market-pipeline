import json
import logging

import pandas as pd
import pytest

from src import quality


def test_real_clean_csv_passes(real_clean_path, caplog):
    with caplog.at_level(logging.INFO, logger="src.quality"):
        assert quality.validate(real_clean_path) == real_clean_path
    assert "result: PASSED" in caplog.text


def test_real_clean_csv_report(real_clean_path):
    report = quality.check(pd.read_csv(real_clean_path))
    assert report["ok"]
    assert report["failures"] == []
    assert report["rows"] >= quality.MIN_ROWS
    assert report["duplicate_slug_count"] == 0
    assert report["duplicate_rank_count"] == 0
    assert report["non_positive_price_count"] == 0
    assert report["rank_min"] == 1
    assert 0 <= report["market_cap_share"] <= 1
    json.dumps(report)  # report must be serializable (logs / XCom)


def test_valid_frame_has_no_failures_or_warnings(make_clean):
    report = quality.check(make_clean(250))
    assert report["ok"]
    assert report["failures"] == []
    assert report["warnings"] == []


def test_min_rows(make_clean, tmp_path):
    report = quality.check(make_clean(199))
    assert not report["ok"]
    assert any("199 rows" in f for f in report["failures"])
    assert quality.check(make_clean(200))["ok"]

    path = tmp_path / "small.csv"
    make_clean(150).to_csv(path, index=False)
    with pytest.raises(ValueError, match="need at least 200"):
        quality.validate(path)


def test_duplicate_slug_fails(make_clean, tmp_path):
    df = make_clean(250)
    df.loc[10, "slug"] = "coin-1"
    report = quality.check(df)
    assert not report["ok"]
    assert report["duplicate_slugs"] == ["coin-1"]

    path = tmp_path / "dup.csv"
    df.to_csv(path, index=False)
    with pytest.raises(ValueError, match="duplicate slugs"):
        quality.validate(path)


def test_duplicate_rank_fails(make_clean, tmp_path):
    df = make_clean(250)
    df.loc[5, "rank"] = 1
    path = tmp_path / "dup_rank.csv"
    df.to_csv(path, index=False)
    with pytest.raises(ValueError, match="duplicate ranks"):
        quality.validate(path)


@pytest.mark.parametrize("bad_price", [0.0, -3.0])
def test_non_positive_price_fails(make_clean, tmp_path, bad_price):
    df = make_clean(250)
    df.loc[42, "price"] = bad_price
    path = tmp_path / "price.csv"
    df.to_csv(path, index=False)
    with pytest.raises(ValueError, match="non-positive prices"):
        quality.validate(path)


def test_all_failures_reported_together(make_clean):
    df = make_clean(100)
    df.loc[1, "slug"] = "coin-1"
    df.loc[2, "price"] = 0
    report = quality.check(df)
    assert len(report["failures"]) == 3


def test_soft_issues_are_warnings_not_failures(make_clean):
    df = make_clean(250)
    df = df[~df["rank"].isin([7, 8])].copy()  # rank gaps
    df.loc[df.index[:60], "volume_24h"] = 0  # many zero-volume rows
    df.loc[df.index[:20], "market_cap"] = float("nan")  # < 95% market cap coverage
    df.loc[df.index[0], "volume_24h"] = -5  # negative volume
    df.loc[df.index[1], "change_24h"] = 548.4  # extreme move
    report = quality.check(df)

    assert report["ok"], report["failures"]
    text = " | ".join(report["warnings"])
    assert "missing ranks" in text
    assert report["rank_gaps"] == [7, 8]
    assert "zero 24h volume" in text
    assert "market_cap" in text and report["market_cap_share"] < 0.95
    assert "negative volume_24h" in text
    assert "change_24h" in text
    assert report["null_counts"]["market_cap"] == 20


def test_missing_required_column_is_failure(make_clean):
    report = quality.check(make_clean(250).drop(columns=["price"]))
    assert not report["ok"]
    assert any("price" in f for f in report["failures"])


def test_validate_logs_warnings(make_clean, tmp_path, caplog):
    df = make_clean(250)
    df = df[df["rank"] != 3]
    path = tmp_path / "gaps.csv"
    df.to_csv(path, index=False)
    with caplog.at_level(logging.INFO, logger="src.quality"):
        quality.validate(path)
    assert any(
        r.levelno == logging.WARNING and "missing ranks" in r.getMessage() for r in caplog.records
    )
