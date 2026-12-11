# ADR-0005: Kafka ingestion with at-least-once delivery into an idempotent SQLite sink

- **Status:** Accepted (alternative ingestion path; the daily batch DAG stays the primary path)
- **Date:** 2026-12-10
- **Implemented in:** `src/streaming/` (`config.py`, `schemas.py`, `producer.py`, `consumer.py`, `admin.py`); `docker-compose.yml` (single KRaft broker `apache/kafka:4.3.2`, auto-create disabled, a `kafka-init` job that creates the topics, Kafka UI on `localhost:8085`); tests in `tests/streaming/`

## Context

The batch DAG produces one file per day. The course also covers streaming. We want an event-driven path where scraped rows are published as events and loaded continuously, and this path must:

- never lose an event, even if the consumer crashes mid-batch;
- never duplicate rows in the database;
- not get stuck on one malformed message;
- keep per-coin ordering.

Kafka transactions (exactly-once semantics) cannot span an external SQLite database.

## Decision

**Topics** (created idempotently by `python -m src.streaming.admin`; partition count is a design decision, so auto-create is not relied on):

| Topic | Partitions | Retention | Purpose |
|---|---|---|---|
| `coingecko.market.raw` | 3 | 7 days (replay a week) | one message per coin row |
| `coingecko.market.dlq` | 1 | 30 days | poison messages plus the error and the original bytes |

Replication factor is 1 (single local broker).

**Message contract** (`schemas.py`, pydantic v2): a JSON `Envelope {event_id, event_type="market.tick", schema_version=1 (Literal), produced_at, source, payload: MarketTick}`. The payload is one raw CSV row. Both sides validate: the producer to fail fast, the consumer because a topic is a public interface. An unknown `schema_version` fails validation and goes to the DLQ.

**Producer** (`producer.py`):
- **Key = coin slug.** Same key, same partition, so all ticks of one coin are ordered, and different coins spread over 3 partitions (parallelism up to 3 consumers).
- `enable.idempotence=true`, `acks=all`, `compression.type=zstd`, `linger.ms=20`, `delivery.timeout.ms=30000`.
- Counts delivery reports and calls `flush()`. Returns the number of messages the broker *acknowledged*. Handles `BufferError` (full local queue) with `poll()` backpressure.
- Sources: `--from-csv data/raw/<date>.csv` (replay) or `--scrape` (live Selenium).

**Consumer** (`consumer.py`), group `sqlite-loader`:
- `enable.auto.commit=false`, `auto.offset.reset=earliest`, `partition.assignment.strategy=cooperative-sticky`.
- Micro-batches: flush at `batch_size` messages or after `batch_timeout_s`.
- Per batch, in strict order: (1) deserialize and validate, setting invalid messages aside as DLQ records; (2) `cleaner.clean()` per `scraped_at` group, then `loader.load()` in **one SQLite transaction**; (3) publish dead letters and wait for acks; (4) **commit offsets**.
- If the process dies before step 4, the batch is redelivered (at-least-once). Redelivery is harmless because the sink is the idempotent upsert on `(coin_id, snapshot_date)` (ADR-0002). The result is effectively-once.
- The consumer calls `loader.load()` with the default `replace_day=False`. A micro-batch holds only part of a day, so deleting "coins not in this batch" would wipe the rest of the day. Replace-day is used only by the batch path, where one CSV is the complete day.
- `sqlite3.OperationalError` (for example "database is locked" while the DAG writes) is retried with exponential backoff (3 attempts). Other DB errors stop the consumer **without** committing.
- Poison messages go to the DLQ, and their offsets are committed together with the good ones, so a partition never blocks.
- SIGINT/SIGTERM handlers give a graceful stop. `--max-messages` and `--idle-timeout` are there for demos and tests.

## Consequences

- (+) No message loss (commit after write), no duplicates (idempotent sink), no stuck partitions (DLQ), per-coin ordering (key).
- (+) Raw events are replayable for 7 days into a fresh database (new group id, or reset offsets).
- (+) Kafka clients are imported lazily, and producer and consumer depend on small `Protocol`s, so the logic is unit-testable without a broker.
- (−) At-least-once means some work is repeated after a crash. That is fine for this sink, but not safe for non-idempotent side effects (for example sending alerts).
- (−) This path runs `cleaner.clean()` but **not** the batch quality gate (`quality.validate`). Row-level validity comes from the pydantic schema and the DB `CHECK`s, while batch-level rules (≥ 200 rows, unique ranks) do not apply to a stream.
- (−) Single broker, RF=1: no fault tolerance. This is a demo setup.
- (−) The layer is verified with in-memory fakes only (`tests/streaming/`). A live run needs Docker (`docker compose up -d`).
- (−) Two writers (DAG and consumer) share one SQLite file. WAL and the busy timeout make that work, but writes are serialized.

## Alternatives considered

| Option | Why not |
|---|---|
| Auto-commit offsets | may commit before the DB write, so a crash loses data (at-most-once) |
| Commit before writing | at-most-once |
| Kafka exactly-once transactions | only cover Kafka→Kafka; cannot include the SQLite write |
| Storing offsets in SQLite in the same transaction | true exactly-once, but more complex; unnecessary with an idempotent upsert |
| Crash or skip on a bad message | crash means a stuck partition; skip means silent data loss |
| Round-robin (no key) | loses per-coin ordering |
| RabbitMQ / Redis Streams | no long retention and replay, and no partitioned consumer-group model as in the course |
