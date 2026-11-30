"""Consume market ticks from Kafka and load them into SQLite in micro-batches.

Delivery semantics: at-least-once + idempotent write = effectively-once
-----------------------------------------------------------------------
For every batch the order is strictly::

    1. deserialize + validate each message   (bad ones are set aside for the DLQ)
    2. cleaner.clean() -> loader.load()      (one SQLite transaction)
    3. publish dead letters, wait for acks
    4. commit the Kafka offsets              <- only now does Kafka forget the messages

If the process dies anywhere before step 4, the offsets are not committed and Kafka
redelivers the whole batch to whichever consumer owns the partition next. So no
message is ever lost (at-least-once) - but some may be processed twice.

Processing twice is harmless because the write is idempotent: market_snapshots has
PRIMARY KEY (coin_id, snapshot_date) and loader.load uses INSERT OR REPLACE / upsert,
so writing the same tick again overwrites the row with identical values. The row count
does not change. At-least-once delivery + idempotent sink = *effectively-once* result,
without Kafka transactions (which cannot span an external database anyway).

The opposite order (commit first, then write) would be at-most-once: a crash between
the two loses the batch forever. That is why ``enable.auto.commit`` is false.

Poison messages never block a partition
---------------------------------------
A message that is not valid JSON / fails the schema is published to the DLQ topic
(with the error and the original bytes) and its offset is committed together with the
good ones. Without a DLQ the consumer would either crash on it forever (stuck partition)
or silently drop it.

A *DB* failure is different: it is not the message's fault, so we retry a few times
and then stop the consumer WITHOUT committing - the batch is redelivered after restart.

CLI::

    python -m src.streaming.consumer --idle-timeout 30 --db data/output.db
"""

from __future__ import annotations

import argparse
import dataclasses
import logging
import signal
import sqlite3
import sys
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from types import FrameType
from typing import Any, Protocol
from uuid import uuid4

import pandas as pd

from src import cleaner, loader
from src.streaming.config import StreamingSettings
from src.streaming.producer import (
    DeliveryReport,
    OutgoingMessage,
    ProducerLike,
    build_producer,
    deliver,
)
from src.streaming.schemas import RAW_COLUMNS, DeadLetter, MarketTick, decode_lossless, from_bytes

log = logging.getLogger(__name__)


# --- tiny client interface (real Kafka adapter below, in-memory fakes in tests) -------


@dataclass(frozen=True, slots=True)
class Offset:
    """Offset to commit = offset of the NEXT message to read (last processed + 1)."""

    topic: str
    partition: int
    offset: int


class MessageLike(Protocol):
    """Subset of ``confluent_kafka.Message`` we use."""

    def key(self) -> bytes | None: ...
    def value(self) -> bytes | None: ...
    def topic(self) -> str | None: ...
    def partition(self) -> int | None: ...
    def offset(self) -> int | None: ...


class ConsumerLike(Protocol):
    def poll_batch(self, max_messages: int, timeout: float) -> list[MessageLike]: ...
    def commit(self, offsets: Sequence[Offset]) -> None: ...
    def close(self) -> None: ...


class KafkaConsumerAdapter:
    """Wraps ``confluent_kafka.Consumer`` behind :class:`ConsumerLike`."""

    def __init__(self, settings: StreamingSettings) -> None:
        from confluent_kafka import Consumer  # lazy: unit tests never import the library

        self._consumer = Consumer(settings.consumer_config())
        self._consumer.subscribe([settings.raw_topic])

    def poll_batch(self, max_messages: int, timeout: float) -> list[MessageLike]:
        from confluent_kafka import KafkaException

        good: list[MessageLike] = []
        for msg in self._consumer.consume(num_messages=max_messages, timeout=timeout):
            err = msg.error()
            if err is None:
                good.append(msg)
            elif err.fatal():
                raise KafkaException(err)
            else:
                # Transient client/broker events (e.g. broker restarting): librdkafka
                # retries internally, we just make them visible.
                log.warning("consumer event: %s", err)
        return good

    def commit(self, offsets: Sequence[Offset]) -> None:
        from confluent_kafka import KafkaException, TopicPartition

        tps = [TopicPartition(o.topic, o.partition, o.offset) for o in offsets]
        try:
            # Synchronous: we want to know the commit happened before taking the next batch.
            result = self._consumer.commit(offsets=tps, asynchronous=False) or []
        except KafkaException as exc:
            # Typical cause: a rebalance moved the partition to another consumer. The DB
            # already has the data; the new owner will reprocess the batch and the upsert
            # makes that harmless. Crashing here would gain nothing.
            log.warning("offset commit failed, batch will be redelivered (idempotent): %s", exc)
            return
        for tp in result:
            if tp.error is not None:
                log.warning("commit failed for %s[%d]: %s", tp.topic, tp.partition, tp.error)

    def close(self) -> None:
        # With auto-commit disabled, close() does NOT commit - it only leaves the group
        # cleanly so the partitions are reassigned immediately instead of after a timeout.
        self._consumer.close()


# --- batch processing -------------------------------------------------------------


class DeadLetterPublishError(RuntimeError):
    """DLQ publish not acknowledged -> must not commit, or the bad message is lost."""


@dataclass(slots=True)
class BatchResult:
    received: int
    valid: int
    loaded_rows: int
    dead_lettered: int
    seconds: float


@dataclass(slots=True)
class RunStats:
    batches: int = 0
    messages: int = 0
    loaded_rows: int = 0
    dead_lettered: int = 0
    seconds: float = 0.0
    batch_results: list[BatchResult] = field(default_factory=list)


def offsets_to_commit(messages: Sequence[MessageLike]) -> list[Offset]:
    """Highest offset per partition + 1 (Kafka convention: commit the *next* position)."""
    highest: dict[tuple[str, int], int] = {}
    for m in messages:
        tp = (m.topic() or "", m.partition() or 0)
        off = m.offset()
        if off is not None and off >= highest.get(tp, -1):
            highest[tp] = off
    return [Offset(t, p, o + 1) for (t, p), o in sorted(highest.items())]


def ticks_to_frame(ticks: Sequence[MarketTick]) -> pd.DataFrame:
    """Rebuild the raw-CSV-shaped frame that cleaner.clean() expects."""
    return pd.DataFrame([t.model_dump(mode="json") for t in ticks], columns=RAW_COLUMNS)


def prepare_for_load(ticks: Sequence[MarketTick]) -> pd.DataFrame:
    """Raw ticks -> cleaned frame with the same column types as the batch pipeline.

    cleaner.clean() de-duplicates by slug, which is right for ONE scrape. A Kafka batch
    can contain several scrapes (e.g. the consumer was down for two days and catches
    up), so we clean each scrape (same scraped_at) separately - otherwise yesterday's
    bitcoin row would be dropped as a "duplicate" of today's and lost. Groups are
    concatenated oldest-first, so if two scrapes hit the same (coin, day) key the newest
    one wins the upsert, exactly like re-running the batch pipeline later that day.
    """
    frame = ticks_to_frame(ticks)
    groups = [cleaner.clean(g) for _, g in frame.groupby("scraped_at", sort=True)]
    groups = [g for g in groups if not g.empty]
    if not groups:
        return frame.iloc[0:0]
    cleaned = pd.concat(groups, ignore_index=True)
    # Same text format the batch path stores (clean CSV -> loader): the snapshot_date
    # string is part of the primary key, so it MUST match for the upsert to dedupe.
    cleaned["scraped_at"] = cleaned["scraped_at"].astype(str)
    cleaned["snapshot_date"] = cleaned["snapshot_date"].astype(str)
    return cleaned


class StreamConsumer:
    """Micro-batching consumer: poll -> validate -> clean -> load -> DLQ -> commit."""

    def __init__(
        self,
        consumer: ConsumerLike,
        conn: sqlite3.Connection,
        dlq_producer: ProducerLike,
        settings: StreamingSettings,
        *,
        load_retries: int = 3,
        retry_backoff_s: float = 0.5,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._consumer = consumer
        self._conn = conn
        self._dlq = dlq_producer
        self._settings = settings
        self._load_retries = load_retries
        self._retry_backoff_s = retry_backoff_s
        self._clock = clock
        self._sleep = sleep
        self._stop_requested = False

    # -- shutdown ------------------------------------------------------------------

    def request_stop(self, signum: int | None = None, _frame: FrameType | None = None) -> None:
        """Signal handler: only set a flag. The loop finishes the current batch, commits, closes."""
        if signum is not None:
            log.info(
                "received %s, finishing current batch then stopping", signal.Signals(signum).name
            )
        self._stop_requested = True

    def install_signal_handlers(self) -> None:
        signal.signal(signal.SIGINT, self.request_stop)
        signal.signal(signal.SIGTERM, self.request_stop)  # docker stop / Airflow kill

    # -- one batch -----------------------------------------------------------------

    def process_batch(self, messages: Sequence[MessageLike]) -> BatchResult:
        started = time.perf_counter()
        ticks: list[MarketTick] = []
        dead: list[OutgoingMessage] = []

        for msg in messages:
            try:
                ticks.append(from_bytes(msg.value()).payload)
            except ValueError as exc:  # pydantic ValidationError and JSON errors are ValueErrors
                dead.append(self._dead_letter(msg, exc))

        loaded = 0
        if ticks:
            frame = prepare_for_load(ticks)
            if not frame.empty:
                self._load_with_retry(frame)  # raises -> no commit below
                loaded = len(frame)

        if dead:
            self._publish_dead_letters(dead)  # raises -> no commit below

        # Reached only if the DB transaction committed and the DLQ acknowledged.
        self._consumer.commit(offsets_to_commit(messages))

        result = BatchResult(
            received=len(messages),
            valid=len(ticks),
            loaded_rows=loaded,
            dead_lettered=len(dead),
            seconds=time.perf_counter() - started,
        )
        log.info(
            "batch: received=%d valid=%d loaded=%d dlq=%d dropped_by_cleaner=%d in %.3fs (%.0f msg/s)",
            result.received,
            result.valid,
            result.loaded_rows,
            result.dead_lettered,
            result.valid - result.loaded_rows,
            result.seconds,
            result.received / result.seconds if result.seconds > 0 else 0.0,
        )
        return result

    def _load_with_retry(self, frame: pd.DataFrame) -> None:
        # loader.load wraps everything in `with conn:` = ONE transaction: either the whole
        # batch is in SQLite or none of it is. OperationalError ("database is locked" while
        # the Airflow batch job writes) is transient -> retry with backoff. Anything else
        # (constraint violation, bug) is not -> fail immediately.
        for attempt in range(1, self._load_retries + 1):
            try:
                loader.load(frame, self._conn)
                return
            except sqlite3.OperationalError as exc:
                if attempt == self._load_retries:
                    raise
                delay = self._retry_backoff_s * 2 ** (attempt - 1)
                log.warning(
                    "DB write failed (%s), retry %d/%d in %.1fs",
                    exc,
                    attempt,
                    self._load_retries,
                    delay,
                )
                self._sleep(delay)

    def _dead_letter(self, msg: MessageLike, exc: Exception) -> OutgoingMessage:
        offset = msg.offset()
        letter = DeadLetter(
            error_type=type(exc).__name__,
            error=str(exc)[:2000],
            consumer_group=self._settings.group_id,
            topic=msg.topic() or "",
            partition=msg.partition() or 0,
            offset=offset if offset is not None else -1,
            original_key=decode_lossless(msg.key()),
            original_value=decode_lossless(msg.value()),
        )
        log.warning(
            "dead-lettering %s[%d]@%d: %s",
            letter.topic,
            letter.partition,
            letter.offset,
            letter.error_type,
        )
        return OutgoingMessage(
            key=msg.key(),  # keep the coin key -> DLQ entries for one coin stay ordered too
            value=letter.model_dump_json().encode("utf-8"),
            headers={"error_type": letter.error_type, "source_topic": letter.topic},
        )

    def _publish_dead_letters(self, dead: list[OutgoingMessage]) -> None:
        report: DeliveryReport = deliver(
            self._dlq, self._settings.dlq_topic, dead, self._settings.flush_timeout_s
        )
        if not report.ok:
            raise DeadLetterPublishError(
                f"{report.failed}/{report.attempted} dead letters not acknowledged: {report.errors}"
            )

    # -- main loop -----------------------------------------------------------------

    def run(self, max_messages: int | None = None, idle_timeout_s: float | None = None) -> RunStats:
        """Consume until stopped, ``max_messages`` processed, or idle for ``idle_timeout_s``.

        A batch is flushed when it holds ``batch_size`` messages or its first message is
        ``batch_timeout_s`` old: big batches = fewer transactions/commits (throughput),
        the timeout bounds latency when traffic is low.
        """
        s = self._settings
        stats = RunStats()
        run_started = self._clock()
        last_message_at = run_started
        batch: list[MessageLike] = []
        batch_started = run_started

        try:
            while not self._stop_requested:
                budget = s.batch_size - len(batch)
                if max_messages is not None:
                    # Never fetch more than we are allowed to process: anything fetched but
                    # not committed would just be redelivered later.
                    budget = min(budget, max_messages - stats.messages - len(batch))
                msgs = self._consumer.poll_batch(budget, s.poll_timeout_s) if budget > 0 else []
                now = self._clock()
                if msgs:
                    if not batch:
                        batch_started = now
                    batch.extend(msgs)
                    last_message_at = now

                limit_reached = (
                    max_messages is not None and stats.messages + len(batch) >= max_messages
                )
                if batch and (
                    len(batch) >= s.batch_size
                    or now - batch_started >= s.batch_timeout_s
                    or limit_reached
                ):
                    self._record(stats, self.process_batch(batch))
                    batch = []

                if limit_reached:
                    log.info("max messages (%d) reached", max_messages)
                    break
                if (
                    idle_timeout_s is not None
                    and not batch
                    and now - last_message_at >= idle_timeout_s
                ):
                    log.info("no messages for %.1fs, stopping", idle_timeout_s)
                    break

            if batch:  # graceful shutdown: finish and commit the batch already in hand
                self._record(stats, self.process_batch(batch))
        finally:
            # Also runs when process_batch raised: we close WITHOUT committing that batch.
            self._consumer.close()

        stats.seconds = self._clock() - run_started
        log.info(
            "consumer stopped: batches=%d messages=%d loaded_rows=%d dlq=%d in %.1fs",
            stats.batches,
            stats.messages,
            stats.loaded_rows,
            stats.dead_lettered,
            stats.seconds,
        )
        return stats

    @staticmethod
    def _record(stats: RunStats, result: BatchResult) -> None:
        stats.batches += 1
        stats.messages += result.received
        stats.loaded_rows += result.loaded_rows
        stats.dead_lettered += result.dead_lettered
        stats.batch_results.append(result)


# --- wiring / CLI -------------------------------------------------------------------


def open_db(path: Path) -> sqlite3.Connection:
    """Same DB setup as the batch pipeline: loader.connect (foreign keys ON, 30 s busy
    timeout so we wait for the Airflow job's lock instead of failing) + loader.init_db
    (idempotent schema/migration, WAL mode so readers never block our writes)."""
    conn = loader.connect(path)
    try:
        loader.init_db(conn)
    except Exception:
        conn.close()
        raise
    return conn


def _positive_int(text: str) -> int:
    value = int(text)
    if value <= 0:
        raise argparse.ArgumentTypeError("must be > 0")
    return value


def _positive_float(text: str) -> float:
    value = float(text)
    if value <= 0:
        raise argparse.ArgumentTypeError("must be > 0")
    return value


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        prog="python -m src.streaming.consumer",
        description="Consume coingecko.market.raw and upsert into SQLite (manual offset commits).",
    )
    p.add_argument(
        "--max-messages", type=_positive_int, help="stop after N messages (default: run forever)"
    )
    p.add_argument(
        "--idle-timeout",
        type=_positive_float,
        metavar="S",
        help="stop after S seconds without messages",
    )
    p.add_argument(
        "--db", type=Path, default=loader.DB_PATH, help=f"SQLite file (default: {loader.DB_PATH})"
    )
    p.add_argument("--batch-size", type=_positive_int, help="override KAFKA_BATCH_SIZE")
    p.add_argument(
        "--batch-timeout", type=_positive_float, metavar="S", help="override KAFKA_BATCH_TIMEOUT_S"
    )
    p.add_argument("--bootstrap-servers", help="override KAFKA_BOOTSTRAP_SERVERS")
    return p.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = parse_args(argv)

    settings = StreamingSettings.from_env()
    overrides: dict[str, Any] = {}
    if args.batch_size:
        overrides["batch_size"] = args.batch_size
    if args.batch_timeout:
        overrides["batch_timeout_s"] = args.batch_timeout
    if args.bootstrap_servers:
        overrides["bootstrap_servers"] = args.bootstrap_servers
    settings = dataclasses.replace(settings, **overrides)

    conn = open_db(args.db)
    dlq = build_producer(settings)
    # Audit trail: one pipeline_runs row per consumer session, like a batch DAG run.
    run_id = f"stream-{settings.group_id}-{datetime.now(UTC):%Y%m%dT%H%M%SZ}-{uuid4().hex[:6]}"
    loader.start_run(conn, run_id, source="cli")
    try:
        app = StreamConsumer(KafkaConsumerAdapter(settings), conn, dlq, settings)
        app.install_signal_handlers()
        stats = app.run(max_messages=args.max_messages, idle_timeout_s=args.idle_timeout)
    except Exception as exc:
        loader.finish_run(conn, run_id, "failed", error=exc)
        raise
    else:
        loader.finish_run(
            conn,
            run_id,
            "success",
            rows_raw=stats.messages,
            rows_clean=stats.messages - stats.dead_lettered,
            rows_loaded=stats.loaded_rows,
        )
    finally:
        dlq.flush(5)
        conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
