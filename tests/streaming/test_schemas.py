"""Message contract: MarketTick validation and Envelope JSON round-trip."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from uuid import UUID

import pytest
from pydantic import ValidationError

from src.streaming.schemas import (
    DeadLetter,
    MarketTick,
    decode_lossless,
    from_bytes,
    make_envelope,
    to_bytes,
)


def raw(**overrides: str) -> dict[str, str]:
    """One row exactly as the scraper / raw CSV produces it: all strings."""
    row = {
        "rank": "1",
        "name": "Bitcoin",
        "symbol": "BTC",
        "slug": "bitcoin",
        "price": "60407.48598076257",
        "change_1h": "0.26535",
        "change_24h": "4.169",
        "change_7d": "-4.6387",
        "change_30d": "-24.5581",
        "volume_24h": "29923436345.181587",
        "market_cap": "1215260768049.9348",
        "fdv": "1215262097014.6265",
        "scraped_at": "2026-11-26T16:34:14+00:00",
    }
    row.update(overrides)
    return row


class TestMarketTick:
    def test_coerces_strings_to_types(self) -> None:
        t = MarketTick.model_validate(raw())
        assert t.rank == 1
        assert t.price == pytest.approx(60407.48598076257)
        assert t.change_7d == pytest.approx(-4.6387)
        assert t.scraped_at == datetime(2026, 11, 26, 16, 34, 14, tzinfo=UTC)

    def test_slug_is_stripped_and_lowercased(self) -> None:
        assert MarketTick.model_validate(raw(slug="  BitCoin ")).slug == "bitcoin"

    @pytest.mark.parametrize("blank", ["", "   "])
    def test_blank_optional_numbers_become_none(self, blank: str) -> None:
        t = MarketTick.model_validate(raw(fdv=blank, market_cap=blank, change_1h=blank))
        assert t.fdv is None and t.market_cap is None and t.change_1h is None

    def test_nan_becomes_none(self) -> None:
        row: dict[str, object] = {**raw(), "volume_24h": float("nan")}
        assert MarketTick.model_validate(row).volume_24h is None

    @pytest.mark.parametrize(
        "field,value",
        [
            ("slug", ""),
            ("slug", "   "),
            ("price", "0"),
            ("price", "-1"),
            ("price", ""),
            ("price", "abc"),
            ("price", "inf"),
            ("rank", ""),
            ("rank", "0"),
            ("scraped_at", "yesterday"),
        ],
    )
    def test_rejects_invalid(self, field: str, value: str) -> None:
        with pytest.raises(ValidationError):
            MarketTick.model_validate(raw(**{field: value}))

    def test_missing_required_field(self) -> None:
        row = raw()
        del row["price"]
        with pytest.raises(ValidationError):
            MarketTick.model_validate(row)

    def test_naive_timestamp_assumed_utc(self) -> None:
        t = MarketTick.model_validate(raw(scraped_at="2026-11-26T16:34:14"))
        assert t.scraped_at.tzinfo is not None
        assert t.scraped_at.utcoffset().total_seconds() == 0

    def test_unknown_fields_ignored(self) -> None:
        # Forward compatibility: a newer producer may add fields.
        t = MarketTick.model_validate({**raw(), "dominance": "52.1"})
        assert not hasattr(t, "dominance")


class TestEnvelope:
    def test_round_trip(self) -> None:
        env = make_envelope(raw(), source="test")
        back = from_bytes(to_bytes(env))
        assert back == env
        assert isinstance(back.event_id, UUID) and back.event_id.version == 4
        assert back.event_type == "market.tick"
        assert back.schema_version == 1
        assert back.source == "test"
        assert back.payload.slug == "bitcoin"

    def test_wire_format_is_plain_json(self) -> None:
        doc = json.loads(to_bytes(make_envelope(raw())))
        assert set(doc) == {
            "event_id",
            "event_type",
            "schema_version",
            "produced_at",
            "source",
            "payload",
        }
        assert doc["payload"]["price"] == pytest.approx(60407.48598076257)
        assert doc["payload"]["fdv"] == pytest.approx(1215262097014.6265)

    def test_event_ids_are_unique(self) -> None:
        assert make_envelope(raw()).event_id != make_envelope(raw()).event_id

    def test_unsupported_schema_version_rejected(self) -> None:
        doc = json.loads(to_bytes(make_envelope(raw())))
        doc["schema_version"] = 2
        with pytest.raises(ValidationError):
            from_bytes(json.dumps(doc).encode())

    @pytest.mark.parametrize("data", [b"not json", b"{}", b"\xff\xfe", b'{"payload": {}}'])
    def test_garbage_rejected_as_value_error(self, data: bytes) -> None:
        # The consumer catches ValueError (pydantic's ValidationError is a subclass).
        with pytest.raises(ValueError):
            from_bytes(data)

    def test_null_value_rejected(self) -> None:
        with pytest.raises(ValueError):
            from_bytes(None)

    def test_envelope_is_immutable(self) -> None:
        env = make_envelope(raw())
        with pytest.raises(ValidationError):
            env.source = "other"  # type: ignore[misc]


def test_dead_letter_keeps_undecodable_bytes() -> None:
    text = decode_lossless(b"ok \xff")
    assert text == "ok \\xff"
    letter = DeadLetter(
        error_type="ValidationError",
        error="boom",
        consumer_group="g",
        topic="t",
        partition=0,
        offset=5,
        original_key=None,
        original_value=text,
    )
    assert json.loads(letter.model_dump_json())["original_value"] == "ok \\xff"
