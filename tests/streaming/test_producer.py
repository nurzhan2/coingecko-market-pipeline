"""Producer logic against an in-memory fake (no broker, no network)."""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

from src.streaming import producer as producer_mod
from src.streaming.config import StreamingSettings
from src.streaming.producer import publish_rows
from src.streaming.schemas import from_bytes

ROOT = Path(__file__).resolve().parents[2]
REAL_RAW = ROOT / "data" / "raw" / "2026-11-26.csv"
SETTINGS = StreamingSettings(bootstrap_servers="fake:9092", flush_timeout_s=1.0)


@dataclass
class Sent:
    topic: str
    value: bytes | None
    key: bytes | None
    headers: dict[str, str] | None


@dataclass
class FakeProducer:
    """Mimics confluent_kafka.Producer: produce() buffers, poll()/flush() fire callbacks.

    fail_keys      -> delivery report with an error for these keys
    stuck_keys     -> never delivered (still "in queue" when flush times out)
    buffer_errors  -> the first N produce() calls raise BufferError (queue full)
    """

    fail_keys: set[bytes] = field(default_factory=set)
    stuck_keys: set[bytes] = field(default_factory=set)
    buffer_errors: int = 0
    sent: list[Sent] = field(default_factory=list)
    _pending: list[tuple[Sent, Callable[[Any, Any], None] | None]] = field(default_factory=list)
    flush_calls: int = 0

    def produce(self, topic, value=None, key=None, *, on_delivery=None, headers=None):  # noqa: ANN001
        if self.buffer_errors:
            self.buffer_errors -= 1
            raise BufferError("Local: Queue full")
        msg = Sent(topic, value, key, headers)
        self.sent.append(msg)
        self._pending.append((msg, on_delivery))

    def poll(self, timeout: float = 0) -> int:
        served = 0
        still: list[tuple[Sent, Any]] = []
        for msg, cb in self._pending:
            if msg.key in self.stuck_keys:
                still.append((msg, cb))
                continue
            if cb is not None:
                cb("delivery failed: broker down" if msg.key in self.fail_keys else None, msg)
            served += 1
        self._pending = still
        return served

    def flush(self, timeout: float = -1) -> int:
        self.flush_calls += 1
        self.poll(timeout)
        return len(self._pending)


def row(slug: str, rank: int = 1, price: str = "1.5", **extra: str) -> dict[str, str]:
    return {
        "rank": str(rank),
        "name": slug.title(),
        "symbol": slug[:3].upper(),
        "slug": slug,
        "price": price,
        "change_1h": "0.1",
        "change_24h": "",
        "change_7d": "-3.4",
        "change_30d": "5.6",
        "volume_24h": "1000000",
        "market_cap": "50000000",
        "fdv": "",
        "scraped_at": "2026-11-26T16:34:14+00:00",
        **extra,
    }


def test_message_key_is_slug_and_value_is_envelope() -> None:
    fake = FakeProducer()
    n = publish_rows([row("bitcoin"), row("Ethereum", rank=2)], fake, settings=SETTINGS)

    assert n == 2
    assert [m.key for m in fake.sent] == [b"bitcoin", b"ethereum"]  # lowercased slug
    assert {m.topic for m in fake.sent} == {"coingecko.market.raw"}
    env = from_bytes(fake.sent[0].value)
    assert env.payload.slug == "bitcoin"
    assert env.payload.change_24h is None  # blank -> None
    assert fake.sent[0].headers == {"event_type": "market.tick", "schema_version": "1"}


def test_same_coin_always_gets_same_key() -> None:
    # Same key -> same partition -> per-coin ordering. Two scrapes of bitcoin must match.
    fake = FakeProducer()
    publish_rows(
        [row("bitcoin"), row("bitcoin", scraped_at="2026-11-27T10:00:00+00:00")],
        fake,
        settings=SETTINGS,
    )
    assert fake.sent[0].key == fake.sent[1].key == b"bitcoin"


def test_returns_only_acknowledged_messages() -> None:
    fake = FakeProducer(fail_keys={b"tether"}, stuck_keys={b"solana"})
    rows = [row("bitcoin"), row("tether", rank=3), row("solana", rank=5), row("bnb", rank=4)]

    assert publish_rows(rows, fake, settings=SETTINGS) == 2
    assert fake.flush_calls == 1  # always flushes before returning


def test_invalid_rows_are_not_published() -> None:
    fake = FakeProducer()
    rows = [
        row("bitcoin"),
        row("", rank=2),
        row("zero", rank=3, price="0"),
        row("blank", rank=4, price=""),
    ]

    assert publish_rows(rows, fake, settings=SETTINGS) == 1
    assert [m.key for m in fake.sent] == [b"bitcoin"]


def test_queue_full_is_retried_not_dropped() -> None:
    fake = FakeProducer(buffer_errors=2)
    assert publish_rows([row("bitcoin")], fake, settings=SETTINGS) == 1
    assert len(fake.sent) == 1


def test_publish_real_raw_csv() -> None:
    if not REAL_RAW.exists():
        pytest.skip(f"{REAL_RAW} not present")
    rows = producer_mod.read_csv_rows(REAL_RAW)
    fake = FakeProducer()

    delivered = publish_rows(rows, fake, settings=SETTINGS)

    assert delivered == len(rows) == 300
    assert all(m.key == json.loads(m.value)["payload"]["slug"].encode() for m in fake.sent)


def test_cli_from_csv_uses_settings_and_exit_code(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    csv_path = tmp_path / "raw.csv"
    rows = [row("bitcoin"), row("ethereum", rank=2)]
    csv_path.write_text(
        ",".join(rows[0]) + "\n" + "\n".join(",".join(r.values()) for r in rows) + "\n"
    )
    fake = FakeProducer()
    monkeypatch.setattr(producer_mod, "build_producer", lambda settings: fake)

    assert producer_mod.main(["--from-csv", str(csv_path)]) == 0
    assert len(fake.sent) == 2

    fake.fail_keys = {b"bitcoin"}
    fake.sent.clear()
    assert producer_mod.main(["--from-csv", str(csv_path)]) == 1  # partial failure -> non-zero


def test_cli_requires_a_source() -> None:
    with pytest.raises(SystemExit):
        producer_mod.parse_args([])
