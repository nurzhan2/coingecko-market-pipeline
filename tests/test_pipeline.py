import logging
import shutil
import sqlite3
import sys

import pytest

from src import cleaner, pipeline


@pytest.fixture
def sandbox(tmp_path, monkeypatch, real_raw_path):
    """Copy the real raw file into tmp_path and point the cleaner there."""
    monkeypatch.setattr(cleaner, "DATA_DIR", tmp_path)
    raw = tmp_path / "raw" / real_raw_path.name
    raw.parent.mkdir()
    shutil.copy(real_raw_path, raw)
    return tmp_path, raw


def test_cli_skip_scrape_runs_end_to_end(sandbox, caplog):
    tmp_path, raw = sandbox
    db_path = tmp_path / "out.db"
    with caplog.at_level(logging.INFO):
        assert pipeline.main(["--skip-scrape", "--raw", str(raw), "--db", str(db_path)]) == 0
        assert pipeline.main(["--skip-scrape", "--raw", str(raw), "--db", str(db_path)]) == 0

    assert (tmp_path / "clean" / raw.name).exists()
    conn = sqlite3.connect(db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM market_snapshots").fetchone()[0] == 300
    finally:
        conn.close()
    for step in ("[clean]", "[validate]", "[load]", "[report]", "PIPELINE REPORT"):
        assert step in caplog.text
    assert "src.scraper" not in sys.modules


def test_summary_contents(sandbox):
    tmp_path, raw = sandbox
    db_path = tmp_path / "out.db"
    pipeline.run(skip_scrape=True, raw_path=raw, db_path=db_path)
    s = pipeline.summarize(db_path)
    assert s["total_rows"] == 300
    assert s["snapshots_per_date"] == [["2026-11-26", 300]]
    assert len(s["top_market_cap"]) == 5
    assert s["top_market_cap"][0][1] == "Bitcoin"
    mcaps = [r[4] for r in s["top_market_cap"]]
    assert mcaps == sorted(mcaps, reverse=True)
    gains = [r[4] for r in s["top_gainers_24h"]]
    assert gains == sorted(gains, reverse=True)
    assert "Bitcoin" in pipeline.format_summary(s)


def test_missing_raw_file_returns_error(tmp_path):
    assert (
        pipeline.main(
            ["--skip-scrape", "--raw", str(tmp_path / "nope.csv"), "--db", str(tmp_path / "x.db")]
        )
        == 1
    )


def test_report_on_missing_db_raises(tmp_path):
    with pytest.raises(FileNotFoundError):
        pipeline.step_report(tmp_path / "missing.db")
