"""Consumer logic against in-memory fakes and a real (tmp_path) SQLite database.

What these tests pin down:
* offsets are committed only AFTER the SQLite transaction succeeded;
* a failing DB write commits nothing (the batch will be redelivered);
* invalid messages go to the DLQ and do not block the partition;
* reprocessing the same batch (redelivery) does not change the row count.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from src import cleaner, loader
from src.streaming import consumer as consumer_mod
from src.streaming.config import StreamingSettings
from src.streaming.consumer import DeadLetterPublishError, Offset, StreamConsumer, offsets_to_commit
from src.streaming.producer import read_csv_rows, rows_to_messages

ROOT = Path(__file__).resolve().parents[2]
SCHEMA = ROOT / "sql" / "schema.sql"
REAL_RAW = ROOT / "data" / "raw" / "2026-11-26.csv"
RAW = "coingecko.market.raw"


# --- fakes ----------------------------------------------------------------------------


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


@dataclass
class FakeMessage:
    _value: bytes | None
    _key: bytes | None = None
    _partition: int = 0
    _offset: int = 0
    _topic: str = RAW

    def key(self) -> bytes | None:
        return self._key

    def value(self) -> bytes | None:
        return self._value

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset


@dataclass
class FakeConsumer:
    """In-memory ConsumerLike. Empty polls advance the fake clock by the poll timeout."""

    messages: list[FakeMessage]
    clock: FakeClock = field(default_factory=FakeClock)
    events: list[str] = field(default_factory=list)
    commits: list[list[Offset]] = field(default_factory=list)
    closed: bool = False
    on_poll: Callable[[int], None] | None = None  # hook: called with the poll number
    polls: int = 0

    def poll_batch(self, max_messages: int, timeout: float) -> list[FakeMessage]:
        self.polls += 1
        if self.on_poll:
            self.on_poll(self.polls)
        out, self.messages = self.messages[:max_messages], self.messages[max_messages:]
        if not out:
            self.clock.now += timeout
        return out

    def commit(self, offsets: Sequence[Offset]) -> None:
        self.events.append("commit")
        self.commits.append(list(offsets))

    def close(self) -> None:
        self.closed = True

    @property
    def committed(self) -> dict[tuple[str, int], int]:
        """Latest committed offset per partition, like the broker would store it."""
        state: dict[tuple[str, int], int] = {}
        for batch in self.commits:
            for o in batch:
                state[(o.topic, o.partition)] = o.offset
        return state


@dataclass
class FakeDlqProducer:
    fail: bool = False
    sent: list[tuple[str, bytes | None, bytes | None]] = field(default_factory=list)
    _cbs: list[tuple[Any, Any]] = field(default_factory=list)

    def produce(self, topic, value=None, key=None, *, on_delivery=None, headers=None):  # noqa: ANN001
        self.sent.append((topic, key, value))
        self._cbs.append((on_delivery, value))

    def poll(self, timeout: float = 0) -> int:
        n = len(self._cbs)
        for cb, value in self._cbs:
            cb("broker unavailable" if self.fail else None, value)
        self._cbs.clear()
        return n

    def flush(self, timeout: float = -1) -> int:
        self.poll()
        return 0

    @property
    def letters(self) -> list[dict[str, Any]]:
        return [json.loads(v) for _, _, v in self.sent]


# --- helpers / fixtures -------------------------------------------------------------------


def raw_row(
    slug: str, rank: int, price: str = "1.5", scraped_at: str = "2026-11-26T16:34:14+00:00"
) -> dict[str, str]:
    return {
        "rank": str(rank),
        "name": slug.title(),
        "symbol": slug[:3].upper(),
        "slug": slug,
        "price": price,
        "change_1h": "0.1",
        "change_24h": "1.2",
        "change_7d": "-3.4",
        "change_30d": "",
        "volume_24h": "1000000",
        "market_cap": "50000000",
        "fdv": "",
        "scraped_at": scraped_at,
    }


def to_messages(
    rows: list[dict[str, str]], partitions: int = 3, start: int = 0
) -> list[FakeMessage]:
    """Produce rows with the real producer code path, then wrap as fake Kafka messages."""
    out_msgs, rejected = rows_to_messages(rows, source="test")
    assert not rejected
    return [
        FakeMessage(m.value, m.key, _partition=i % partitions, _offset=start + i // partitions)
        for i, m in enumerate(out_msgs)
    ]


@pytest.fixture
def conn(tmp_path: Path) -> Iterator[sqlite3.Connection]:
    c = sqlite3.connect(tmp_path / "stream.db")
    c.execute("PRAGMA foreign_keys = ON")
    c.executescript(SCHEMA.read_text(encoding="utf-8"))
    yield c
    c.close()


@pytest.fixture
def settings() -> StreamingSettings:
    return StreamingSettings(
        bootstrap_servers="fake:9092", batch_size=100, batch_timeout_s=2.0, poll_timeout_s=1.0
    )


def make_app(
    conn: sqlite3.Connection,
    settings: StreamingSettings,
    messages: list[FakeMessage],
    dlq: FakeDlqProducer | None = None,
    sleeps: list[float] | None = None,
) -> tuple[StreamConsumer, FakeConsumer, FakeDlqProducer]:
    fake = FakeConsumer(messages)
    dlq = dlq or FakeDlqProducer()
    app = StreamConsumer(
        fake,
        conn,
        dlq,
        settings,
        clock=fake.clock,
        sleep=(sleeps.append if sleeps is not None else (lambda s: None)),
    )
    return app, fake, dlq


def count(conn: sqlite3.Connection) -> int:
    return conn.execute("SELECT COUNT(*) FROM market_snapshots").fetchone()[0]


# --- commit ordering -------------------------------------------------------------------


def test_valid_batch_is_loaded_then_committed(conn, settings) -> None:
    msgs = to_messages(
        [raw_row(s, i + 1) for i, s in enumerate(["bitcoin", "ethereum", "tether", "bnb"])]
    )
    app, fake, dlq = make_app(conn, settings, msgs)

    result = app.process_batch(msgs)

    assert result.loaded_rows == 4 and result.dead_lettered == 0
    assert count(conn) == 4
    # partitions: 0 -> offsets 0,1 ; 1 -> 0 ; 2 -> 0  ==> commit next position = last + 1
    assert fake.commits == [[Offset(RAW, 0, 2), Offset(RAW, 1, 1), Offset(RAW, 2, 1)]]
    assert dlq.sent == []


def test_commit_happens_only_after_db_write(conn, settings, monkeypatch) -> None:
    msgs = to_messages([raw_row("bitcoin", 1)])
    app, fake, _ = make_app(conn, settings, msgs)
    real_load = loader.load

    def spy_load(df: pd.DataFrame, c: sqlite3.Connection) -> None:
        fake.events.append("db-write-start")
        real_load(df, c)
        fake.events.append("db-write-committed")

    monkeypatch.setattr(loader, "load", spy_load)
    app.process_batch(msgs)

    assert fake.events == ["db-write-start", "db-write-committed", "commit"]


def test_failing_db_write_does_not_commit(conn, settings, monkeypatch) -> None:
    msgs = to_messages([raw_row("bitcoin", 1), raw_row("ethereum", 2)])
    app, fake, _ = make_app(conn, settings, msgs)

    def broken_load(df, c):  # noqa: ANN001
        raise sqlite3.IntegrityError("simulated constraint failure")

    monkeypatch.setattr(loader, "load", broken_load)

    with pytest.raises(sqlite3.IntegrityError):
        app.run(idle_timeout_s=5)

    assert fake.commits == []  # Kafka still has the batch -> redelivered after restart
    assert fake.closed  # consumer left the group cleanly
    assert count(conn) == 0


def test_db_write_is_one_transaction(conn, settings) -> None:
    # loader.load inserts coins first, then snapshots. If the snapshot insert fails,
    # the coins insert must be rolled back too: nothing of the batch may remain.
    msgs = to_messages([raw_row("bitcoin", 1), raw_row("ethereum", 2)])
    app, fake, _ = make_app(conn, settings, msgs)
    conn.execute("DROP TABLE market_snapshots")

    with pytest.raises(sqlite3.OperationalError):
        app.process_batch(msgs)
    assert conn.execute("SELECT COUNT(*) FROM coins").fetchone()[0] == 0
    assert fake.commits == []


def test_transient_db_error_is_retried_then_committed(conn, settings, monkeypatch) -> None:
    msgs = to_messages([raw_row("bitcoin", 1)])
    sleeps: list[float] = []
    app, fake, _ = make_app(conn, settings, msgs, sleeps=sleeps)
    real_load = loader.load
    calls = {"n": 0}

    def flaky_load(df, c):  # noqa: ANN001
        calls["n"] += 1
        if calls["n"] < 3:
            raise sqlite3.OperationalError("database is locked")
        real_load(df, c)

    monkeypatch.setattr(loader, "load", flaky_load)
    app.process_batch(msgs)

    assert calls["n"] == 3
    assert sleeps == [0.5, 1.0]  # exponential backoff
    assert len(fake.commits) == 1 and count(conn) == 1


def test_retries_exhausted_does_not_commit(conn, settings, monkeypatch) -> None:
    msgs = to_messages([raw_row("bitcoin", 1)])
    app, fake, _ = make_app(conn, settings, msgs)

    def locked(df, c):  # noqa: ANN001
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(loader, "load", locked)
    with pytest.raises(sqlite3.OperationalError):
        app.process_batch(msgs)
    assert fake.commits == []


# --- dead-letter queue -----------------------------------------------------------------


def test_invalid_messages_go_to_dlq_and_do_not_block_partition(conn, settings) -> None:
    good = to_messages([raw_row("bitcoin", 1), raw_row("ethereum", 2)], partitions=1)
    bad_schema = json.loads(good[0].value())
    bad_schema["payload"]["price"] = 0
    msgs = [
        good[0],
        FakeMessage(b"this is not json", b"garbage", _offset=2),
        FakeMessage(json.dumps(bad_schema).encode(), b"bitcoin", _offset=3),
        FakeMessage(None, b"tombstone", _offset=4),
        good[1],  # offset 1, but after the poison messages in this batch
    ]
    app, fake, dlq = make_app(conn, settings, msgs)

    result = app.process_batch(msgs)

    assert (result.received, result.valid, result.loaded_rows, result.dead_lettered) == (5, 2, 2, 3)
    assert count(conn) == 2
    # every message - good and bad - is committed: the partition moves on
    assert fake.commits == [[Offset(RAW, 0, 5)]]

    assert {t for t, _, _ in dlq.sent} == {"coingecko.market.dlq"}
    assert [k for _, k, _ in dlq.sent] == [
        b"garbage",
        b"bitcoin",
        b"tombstone",
    ]  # original keys kept
    letters = dlq.letters
    assert letters[0]["original_value"] == "this is not json"
    assert letters[0]["offset"] == 2 and letters[0]["topic"] == RAW
    assert letters[0]["consumer_group"] == "sqlite-loader"
    assert letters[1]["error_type"] == "ValidationError" and "price" in letters[1]["error"]
    assert json.loads(letters[1]["original_value"])["payload"]["price"] == 0
    assert letters[2]["original_value"] is None


def test_dlq_publish_failure_does_not_commit(conn, settings) -> None:
    msgs = [*to_messages([raw_row("bitcoin", 1)]), FakeMessage(b"{broken", b"x", _offset=1)]
    app, fake, _ = make_app(conn, settings, msgs, dlq=FakeDlqProducer(fail=True))

    with pytest.raises(DeadLetterPublishError):
        app.process_batch(msgs)
    # The DB write already happened (idempotent), but without the commit the bad
    # message is redelivered instead of being lost.
    assert fake.commits == []


def test_all_invalid_batch_still_commits(conn, settings) -> None:
    msgs = [FakeMessage(b"x", _offset=0), FakeMessage(b"y", _offset=1)]
    app, fake, dlq = make_app(conn, settings, msgs)
    app.process_batch(msgs)
    assert len(dlq.sent) == 2 and fake.commits == [[Offset(RAW, 0, 2)]] and count(conn) == 0


# --- idempotency / effectively-once ----------------------------------------------------


def test_reprocessing_same_batch_keeps_row_count(conn, settings) -> None:
    rows = [raw_row(f"coin-{i}", i + 1, price=str(1 + i)) for i in range(50)]
    msgs = to_messages(rows)

    app, _, _ = make_app(conn, settings, msgs)
    app.process_batch(msgs)
    before = conn.execute("SELECT * FROM market_snapshots ORDER BY coin_id").fetchall()

    # Crash after the DB write but before the commit -> Kafka redelivers the batch
    # to a fresh consumer. The upsert on (coin_id, snapshot_date) absorbs it.
    app2, _, _ = make_app(conn, settings, list(msgs))
    app2.run(idle_timeout_s=3)

    after = conn.execute("SELECT * FROM market_snapshots ORDER BY coin_id").fetchall()
    assert len(after) == len(before) == 50
    assert after == before
    assert conn.execute("SELECT COUNT(*) FROM coins").fetchone()[0] == 50


def test_two_scrapes_in_one_batch_are_both_kept(conn, settings) -> None:
    # cleaner.clean() dedupes by slug; the consumer must clean per scrape, or day 1 is lost.
    msgs = to_messages(
        [
            raw_row("bitcoin", 1, price="100", scraped_at="2026-11-26T16:00:00+00:00"),
            raw_row("bitcoin", 1, price="110", scraped_at="2026-11-27T16:00:00+00:00"),
        ]
    )
    app, _, _ = make_app(conn, settings, msgs)
    app.process_batch(msgs)
    rows = conn.execute(
        "SELECT snapshot_date, price FROM market_snapshots ORDER BY snapshot_date"
    ).fetchall()
    assert rows == [("2026-11-26", 100.0), ("2026-11-27", 110.0)]


def test_later_scrape_same_day_wins(conn, settings) -> None:
    msgs = to_messages(
        [
            raw_row("bitcoin", 1, price="120", scraped_at="2026-11-26T18:00:00+00:00"),
            raw_row("bitcoin", 1, price="100", scraped_at="2026-11-26T09:00:00+00:00"),
        ]
    )
    app, _, _ = make_app(conn, settings, msgs)
    app.process_batch(msgs)
    assert conn.execute("SELECT price FROM market_snapshots").fetchall() == [(120.0,)]


def test_stream_and_batch_paths_store_identical_rows(conn, settings, tmp_path) -> None:
    """Same raw CSV through Kafka path vs. the existing batch path -> identical tables."""
    if not REAL_RAW.exists():
        pytest.skip(f"{REAL_RAW} not present")

    # batch path: raw CSV -> clean -> clean CSV -> load (what Airflow does)
    clean_csv = tmp_path / "clean.csv"
    cleaner.clean(pd.read_csv(REAL_RAW)).to_csv(clean_csv, index=False)
    batch_conn = sqlite3.connect(tmp_path / "batch.db")
    batch_conn.executescript(SCHEMA.read_text(encoding="utf-8"))
    loader.load(pd.read_csv(clean_csv), batch_conn)

    # stream path - fully deterministic: one size-based batch holding the whole file
    # (no time-based flush, no idle timeout), stopped by the message count.
    msgs = to_messages(read_csv_rows(REAL_RAW))
    one_batch = StreamingSettings(batch_size=len(msgs), batch_timeout_s=1e9, poll_timeout_s=1.0)
    app, fake, _ = make_app(conn, one_batch, msgs)
    stats = app.run(max_messages=len(msgs))

    q = (
        "SELECT c.slug, c.name, c.symbol, s.snapshot_date, s.scraped_at, s.rank, s.price, s.change_1h, "
        "s.change_24h, s.change_7d, s.change_30d, s.volume_24h, s.market_cap, s.fdv "
        "FROM market_snapshots s JOIN coins c ON c.id = s.coin_id ORDER BY c.slug"
    )
    streamed, batched = conn.execute(q).fetchall(), batch_conn.execute(q).fetchall()
    batch_conn.close()
    assert stats.messages == 300 and stats.batches == 1
    assert fake.commits and not fake.messages
    assert len(streamed) == len(batched) > 0
    for st, ba in zip(streamed, batched, strict=True):
        assert st[:6] == ba[:6]  # slug, name, symbol, snapshot_date (PK!), scraped_at, rank
        # Floats only up to the last digit: pandas' default CSV float parser is not
        # round-trip exact, so the batch path (via clean CSV) may differ in the 17th digit.
        assert st[6:] == pytest.approx(ba[6:], rel=1e-12, nan_ok=True)


# --- micro-batching & lifecycle ----------------------------------------------------------


def test_batches_flush_by_size(conn, settings) -> None:
    s = StreamingSettings(batch_size=3, batch_timeout_s=60, poll_timeout_s=1.0)
    msgs = to_messages([raw_row(f"c{i}", i + 1) for i in range(7)], partitions=1)
    app, fake, _ = make_app(conn, s, msgs)

    stats = app.run(idle_timeout_s=5)

    assert [b.received for b in stats.batch_results] == [3, 3, 1]
    assert fake.committed == {(RAW, 0): 7}
    assert count(conn) == 7 and fake.closed


def test_partial_batch_flushes_after_timeout(conn, settings) -> None:
    s = StreamingSettings(batch_size=100, batch_timeout_s=2.0, poll_timeout_s=1.0)
    msgs = to_messages([raw_row("bitcoin", 1)])
    app, fake, _ = make_app(conn, s, msgs)
    flushed_at: list[float] = []
    real = app.process_batch

    def spy(batch):  # noqa: ANN001
        flushed_at.append(fake.clock.now)
        return real(batch)

    app.process_batch = spy  # type: ignore[method-assign]
    app.run(idle_timeout_s=30)

    assert flushed_at == [2.0]  # flushed by the 2 s timeout, long before the 30 s idle stop


def test_max_messages_stops_without_overfetching(conn, settings) -> None:
    s = StreamingSettings(batch_size=3, batch_timeout_s=60, poll_timeout_s=1.0)
    msgs = to_messages([raw_row(f"c{i}", i + 1) for i in range(10)], partitions=1)
    app, fake, _ = make_app(conn, s, msgs)

    stats = app.run(max_messages=4)

    assert stats.messages == 4
    assert len(fake.messages) == 6  # never fetched -> nothing uncommitted in memory
    assert fake.committed == {(RAW, 0): 4}


def test_stop_signal_finishes_current_batch_and_commits(conn, settings) -> None:
    s = StreamingSettings(batch_size=100, batch_timeout_s=60, poll_timeout_s=1.0)
    msgs = to_messages([raw_row("a", 1), raw_row("b", 2)], partitions=1)
    app, fake, _ = make_app(conn, s, msgs)

    def sigterm_on_second_poll(n: int) -> None:
        if n == 2:
            app.request_stop()  # what the SIGTERM handler does

    fake.on_poll = sigterm_on_second_poll
    stats = app.run()  # no idle timeout: only the signal can stop it

    assert stats.messages == 2
    assert fake.committed == {(RAW, 0): 2}  # half-full batch was still written + committed
    assert count(conn) == 2 and fake.closed


def test_offsets_to_commit_is_max_plus_one_per_partition() -> None:
    msgs = [FakeMessage(b"", _partition=p, _offset=o) for p, o in [(1, 7), (0, 3), (1, 5), (0, 4)]]
    assert offsets_to_commit(msgs) == [Offset(RAW, 0, 5), Offset(RAW, 1, 8)]


def test_open_db_creates_schema(tmp_path) -> None:
    c = consumer_mod.open_db(tmp_path / "sub" / "new.db")
    try:
        tables = {r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        assert {"coins", "market_snapshots"} <= tables
        assert c.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    finally:
        c.close()


def test_cli_main_end_to_end_with_fakes(tmp_path, monkeypatch) -> None:
    """main(): opens the DB, records a pipeline_runs audit row, consumes, commits."""
    msgs = to_messages([raw_row("bitcoin", 1), raw_row("ethereum", 2)])
    msgs.append(FakeMessage(b"garbage", b"x", _partition=2, _offset=7))
    fake = FakeConsumer(msgs)
    dlq = FakeDlqProducer()
    monkeypatch.setattr(consumer_mod, "KafkaConsumerAdapter", lambda settings: fake)
    monkeypatch.setattr(consumer_mod, "build_producer", lambda settings: dlq)
    monkeypatch.setattr(consumer_mod.StreamConsumer, "install_signal_handlers", lambda self: None)
    db = tmp_path / "cli.db"

    assert consumer_mod.main(["--db", str(db), "--max-messages", "3"]) == 0

    assert fake.closed and fake.committed == {(RAW, 0): 1, (RAW, 1): 1, (RAW, 2): 8}
    assert len(dlq.sent) == 1
    c = sqlite3.connect(db)
    try:
        assert count(c) == 2
        run = c.execute(
            "SELECT status, rows_raw, rows_clean, rows_loaded FROM pipeline_runs"
        ).fetchall()
        assert run == [("success", 3, 2, 2)]
    finally:
        c.close()


def test_cli_help_and_validation() -> None:
    with pytest.raises(SystemExit) as exc:
        consumer_mod.parse_args(["--help"])
    assert exc.value.code == 0
    with pytest.raises(SystemExit):
        consumer_mod.parse_args(["--max-messages", "0"])
    args = consumer_mod.parse_args(["--max-messages", "5", "--idle-timeout", "2.5", "--db", "x.db"])
    assert (args.max_messages, args.idle_timeout, args.db) == (5, 2.5, Path("x.db"))
