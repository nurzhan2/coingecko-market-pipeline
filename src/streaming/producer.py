"""Publish scraped CoinGecko rows to Kafka.

Delivery guarantees on the producing side
-----------------------------------------
* ``enable.idempotence=true`` + ``acks=all`` (see config.py): a retry after a network
  error never duplicates or reorders a message inside a partition.
* ``produce()`` is asynchronous - it only puts the message in a local buffer. The real
  result arrives later in a *delivery report* callback. We count those reports, and
  ``flush(timeout)`` at the end waits for all of them, so ``publish_rows`` returns the
  number of messages the broker actually acknowledged, not the number we tried to send.

Why the message key is the coin slug
------------------------------------
Kafka hashes the key to choose the partition: same key -> same partition. Order is
guaranteed only *within* a partition, so keying by slug means all ticks of "bitcoin"
are stored and consumed in the order they were produced, while different coins are
spread over the 3 partitions and processed in parallel by up to 3 consumers.

CLI::

    python -m src.streaming.producer --from-csv data/raw/2026-11-26.csv
    python -m src.streaming.producer --scrape --pages 3
"""

from __future__ import annotations

import argparse
import csv
import dataclasses
import logging
import sys
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

from src.streaming.config import StreamingSettings
from src.streaming.schemas import (
    EVENT_TYPE,
    SCHEMA_VERSION,
    ValidationError,
    make_envelope,
    to_bytes,
)

log = logging.getLogger(__name__)

DeliveryCallback = Callable[[Any, Any], None]  # (KafkaError | None, Message)


class ProducerLike(Protocol):
    """The 3 methods of ``confluent_kafka.Producer`` we use - fakes implement just these."""

    def produce(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
        *,
        on_delivery: DeliveryCallback | None = None,
        headers: dict[str, str | bytes | None] | None = None,
    ) -> None: ...

    def poll(self, timeout: float = ...) -> int: ...

    def flush(self, timeout: float = ...) -> int: ...


@dataclass(frozen=True, slots=True)
class OutgoingMessage:
    key: bytes | None
    value: bytes
    headers: dict[str, str | bytes | None] = field(default_factory=dict)


@dataclass(slots=True)
class DeliveryReport:
    attempted: int = 0
    delivered: int = 0
    failed: int = 0
    errors: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return self.attempted == self.delivered


def build_producer(settings: StreamingSettings) -> ProducerLike:
    """Real confluent-kafka producer (lazy import keeps unit tests library-free)."""
    from confluent_kafka import Producer

    return Producer(settings.producer_config())


def deliver(
    producer: ProducerLike,
    topic: str,
    messages: Iterable[OutgoingMessage],
    flush_timeout_s: float,
) -> DeliveryReport:
    """Produce messages and wait for their delivery reports. Shared by producer and DLQ.

    Returns the report instead of raising, so the caller decides what a failure means
    (CLI exit code for the producer; "do not commit offsets" for the consumer's DLQ).
    """
    report = DeliveryReport()

    def on_delivery(err: Any, msg: Any) -> None:
        # Called from poll()/flush() on this same thread - no locking needed.
        if err is not None:
            report.failed += 1
            if len(report.errors) < 10:  # keep logs readable on mass failure
                report.errors.append(str(err))
        else:
            report.delivered += 1

    for m in messages:
        report.attempted += 1
        _produce_with_backpressure(producer, topic, m, on_delivery)
        # poll(0) serves delivery callbacks of earlier messages without blocking,
        # so the local queue does not grow unbounded on large inputs.
        producer.poll(0)

    # flush() blocks until every message is acknowledged or the timeout expires;
    # it returns how many are still undelivered.
    remaining = producer.flush(flush_timeout_s)
    if remaining:
        report.failed += remaining
        report.errors.append(
            f"{remaining} message(s) still in queue after {flush_timeout_s}s flush"
        )
    return report


def _produce_with_backpressure(
    producer: ProducerLike, topic: str, m: OutgoingMessage, on_delivery: DeliveryCallback
) -> None:
    # BufferError = local queue full (broker slower than us). Wait for in-flight
    # deliveries to drain, then retry - instead of dropping the message.
    for _ in range(10):
        try:
            producer.produce(topic, m.value, m.key, on_delivery=on_delivery, headers=m.headers)
            return
        except BufferError:
            producer.poll(1.0)
    raise BufferError("producer queue still full after 10 retries")


def rows_to_messages(
    rows: Iterable[Mapping[str, Any]], source: str
) -> tuple[list[OutgoingMessage], list[tuple[Mapping[str, Any], str]]]:
    """Validate rows into (messages, rejected). Invalid rows are not published."""
    messages: list[OutgoingMessage] = []
    rejected: list[tuple[Mapping[str, Any], str]] = []
    for row in rows:
        try:
            env = make_envelope(row, source=source)
        except ValidationError as exc:
            rejected.append((row, _short_error(exc)))
            continue
        messages.append(
            OutgoingMessage(
                key=env.payload.slug.encode("utf-8"),  # same coin -> same partition
                value=to_bytes(env),
                # Headers let tools (Kafka UI, routers) see the type without parsing JSON.
                headers={"event_type": EVENT_TYPE, "schema_version": str(SCHEMA_VERSION)},
            )
        )
    return messages, rejected


def publish_rows(
    rows: Iterable[Mapping[str, Any]],
    producer: ProducerLike | None = None,
    *,
    settings: StreamingSettings | None = None,
    source: str = "coingecko-scraper",
) -> int:
    """Validate rows, publish them keyed by slug, return the number broker-acknowledged."""
    settings = settings or StreamingSettings.from_env()
    producer = producer or build_producer(settings)

    messages, rejected = rows_to_messages(rows, source)
    for row, err in rejected[:10]:
        log.warning("skipping invalid row slug=%r: %s", row.get("slug"), err)
    if rejected:
        log.warning("%d row(s) rejected by schema validation, not published", len(rejected))

    started = time.perf_counter()
    report = deliver(producer, settings.raw_topic, messages, settings.flush_timeout_s)
    elapsed = time.perf_counter() - started

    log.info(
        "published %d/%d messages to %s in %.2fs (%.0f msg/s), %d failed",
        report.delivered,
        report.attempted,
        settings.raw_topic,
        elapsed,
        report.delivered / elapsed if elapsed > 0 else 0.0,
        report.failed,
    )
    for err in report.errors:
        log.error("delivery failed: %s", err)
    return report.delivered


def _short_error(exc: ValidationError) -> str:
    return "; ".join(f"{'.'.join(map(str, e['loc']))}: {e['msg']}" for e in exc.errors())


def read_csv_rows(path: Path) -> list[dict[str, str]]:
    # csv (not pandas): keep values as the scraper wrote them - strings - and let
    # the schema do all the typing.
    with path.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        prog="python -m src.streaming.producer",
        description="Publish CoinGecko market rows to Kafka (key = coin slug).",
    )
    src = p.add_mutually_exclusive_group(required=True)
    src.add_argument("--from-csv", type=Path, metavar="PATH", help="replay a raw CSV file")
    src.add_argument("--scrape", action="store_true", help="scrape CoinGecko live with Selenium")
    p.add_argument(
        "--pages", type=int, default=3, help="pages to scrape with --scrape (100 coins each)"
    )
    p.add_argument("--bootstrap-servers", help="override KAFKA_BOOTSTRAP_SERVERS")
    return p.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = parse_args(argv)
    settings = StreamingSettings.from_env()
    if args.bootstrap_servers:
        settings = dataclasses.replace(settings, bootstrap_servers=args.bootstrap_servers)

    if args.scrape:
        from src import scraper  # lazy: Selenium/Chrome only needed for live scraping

        rows: Sequence[Mapping[str, Any]] = scraper.scrape(args.pages)
        source = "coingecko-scraper"
    else:
        rows = read_csv_rows(args.from_csv)
        source = f"csv:{args.from_csv.name}"

    delivered = publish_rows(rows, settings=settings, source=source)
    # Non-zero exit if anything was rejected or not acknowledged, so Airflow/CI notice.
    return 0 if delivered == len(rows) else 1


if __name__ == "__main__":
    sys.exit(main())
