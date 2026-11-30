"""Message contract between producer and consumer (pydantic v2).

Every Kafka message value is one JSON ``Envelope``::

    {
      "event_id": "6f1c...",            # uuid4, unique per event (tracing, dedup if ever needed)
      "event_type": "market.tick",
      "schema_version": 1,              # bump on breaking payload changes
      "produced_at": "2026-11-26T16:34:20Z",
      "source": "coingecko-scraper",
      "payload": { ...one MarketTick = one coin row... }
    }

Why an envelope: metadata (id, type, version, time) is separated from the business
payload, so the consumer can reject an unknown version *before* touching the data,
and the payload stays identical to one row of the raw CSV.

Why validate on both sides: the producer validates to fail fast at the edge; the
consumer validates again because a topic is a public interface - anyone (an older
producer, a manual ``kafka-console-producer``) can write to it. Anything that fails
consumer-side validation goes to the dead-letter queue instead of crashing the loader.
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any, Final, Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

SCHEMA_VERSION: Final = 1
EVENT_TYPE: Final = "market.tick"

# Optional numeric columns: the scraper writes "" when CoinGecko shows "-".
OPTIONAL_NUMERIC = (
    "change_1h",
    "change_24h",
    "change_7d",
    "change_30d",
    "volume_24h",
    "market_cap",
    "fdv",
)

# Column order of the raw CSV / scraper dict - the consumer rebuilds this frame for cleaner.clean.
RAW_COLUMNS = [
    "rank",
    "name",
    "symbol",
    "slug",
    "price",
    *OPTIONAL_NUMERIC,
    "scraped_at",
]


def _blank_to_none(value: Any) -> Any:
    """'' / '  ' / None / NaN -> None; everything else is passed on for normal coercion."""
    if value is None:
        return None
    if isinstance(value, str) and not value.strip():
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    return value


class MarketTick(BaseModel):
    """One coin row of one scrape - mirrors the raw CSV columns, but typed."""

    # extra="ignore": unknown fields from a newer producer do not break this consumer
    # (forward compatibility). frozen: a validated tick is an immutable value.
    model_config = ConfigDict(extra="ignore", frozen=True, str_strip_whitespace=True)

    rank: int = Field(gt=0)
    name: str = Field(min_length=1)
    symbol: str = Field(min_length=1)
    slug: str = Field(min_length=1)
    price: float = Field(gt=0)  # NaN/inf are rejected below
    change_1h: float | None = None
    change_24h: float | None = None
    change_7d: float | None = None
    change_30d: float | None = None
    volume_24h: float | None = None
    market_cap: float | None = None
    fdv: float | None = None
    scraped_at: datetime

    @field_validator("slug")
    @classmethod
    def _slug_lower(cls, v: str) -> str:
        # slug is the business key (DB UNIQUE + Kafka message key): normalise it once here.
        return v.lower()

    @field_validator("rank", "price", *OPTIONAL_NUMERIC, mode="before")
    @classmethod
    def _coerce_blank(cls, v: Any) -> Any:
        return _blank_to_none(v)

    @field_validator("price", *OPTIONAL_NUMERIC)
    @classmethod
    def _finite(cls, v: float | None) -> float | None:
        if v is not None and not math.isfinite(v):
            raise ValueError("must be a finite number")
        return v

    @field_validator("scraped_at")
    @classmethod
    def _aware_utc(cls, v: datetime) -> datetime:
        # The scraper writes UTC with "+00:00"; a naive timestamp is assumed to be UTC
        # so that snapshot_date (derived from it) never shifts by the local timezone.
        if v.tzinfo is None:
            return v.replace(tzinfo=UTC)
        return v.astimezone(UTC)


class Envelope(BaseModel):
    model_config = ConfigDict(extra="ignore", frozen=True)

    event_id: UUID = Field(default_factory=uuid4)
    event_type: Literal["market.tick"] = EVENT_TYPE
    # Literal[1]: a message with schema_version 2 fails validation -> DLQ, instead of
    # being half-understood by this (version 1) consumer.
    schema_version: Literal[1] = SCHEMA_VERSION
    produced_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    source: str = "coingecko-scraper"
    payload: MarketTick


class DeadLetter(BaseModel):
    """What we publish to the DLQ: the error plus everything needed to replay the message."""

    error_type: str
    error: str
    failed_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    consumer_group: str
    topic: str
    partition: int
    offset: int
    original_key: str | None
    # Original bytes decoded as UTF-8; undecodable bytes are kept as \x.. escapes.
    original_value: str | None


# --- (de)serialization helpers ------------------------------------------------------


def make_envelope(row: Mapping[str, Any], source: str = "coingecko-scraper") -> Envelope:
    """Raw scraper row (dict of strings) -> validated Envelope. Raises ValidationError."""
    return Envelope(source=source, payload=MarketTick.model_validate(dict(row)))


def to_bytes(envelope: Envelope) -> bytes:
    return envelope.model_dump_json().encode("utf-8")


def from_bytes(data: bytes | str | None) -> Envelope:
    """Kafka message value -> Envelope. Raises ValidationError on bad JSON or bad data."""
    if data is None:
        # A null value (tombstone) is not a valid market event.
        raise ValueError("message value is empty (null)")
    return Envelope.model_validate_json(data)


def decode_lossless(data: bytes | str | None) -> str | None:
    """Best-effort text form of raw bytes for the DLQ (never raises)."""
    if data is None or isinstance(data, str):
        return data
    return data.decode("utf-8", errors="backslashreplace")


__all__ = [
    "EVENT_TYPE",
    "RAW_COLUMNS",
    "SCHEMA_VERSION",
    "DeadLetter",
    "Envelope",
    "MarketTick",
    "ValidationError",
    "decode_lossless",
    "from_bytes",
    "make_envelope",
    "to_bytes",
]
