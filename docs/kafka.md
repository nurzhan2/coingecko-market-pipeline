# Event streaming with Apache Kafka

The batch pipeline (Airflow: scrape → clean → validate → load) writes one CSV per day.
The streaming layer publishes the same scraped rows as **events** to Kafka; a consumer
group turns them into the same SQLite rows. Both paths share `cleaner.clean()` and
`loader.load()`, so they produce identical tables (this is checked by
`test_stream_and_batch_paths_store_identical_rows`).

One difference: the batch path loads a complete day per CSV and calls
`loader.load(..., replace_day=True)`, which also deletes that day's rows for coins that
are no longer in the file. The consumer keeps the default `replace_day=False`, because it
loads one day in several micro-batches; deleting "coins not in this batch" would wipe the
rest of the day.

## Architecture

```mermaid
flowchart LR
    S["Selenium scraper<br/>scraper.scrape()"] -->|rows| P["producer.py<br/>publish_rows()<br/>key = slug"]
    CSV["data/raw/*.csv<br/>(replay)"] -->|rows| P
    P -->|"idempotent, acks=all, zstd"| T

    subgraph K["Kafka (KRaft, 1 broker)"]
        T["coingecko.market.raw<br/>P0 | P1 | P2<br/>retention 7 d"]
        D["coingecko.market.dlq<br/>1 partition<br/>retention 30 d"]
    end

    T --> G
    subgraph G["consumer group: sqlite-loader"]
        C1["consumer.py<br/>micro-batch"]
    end
    C1 -->|"valid: clean() → load()<br/>1 transaction"| DB[("SQLite<br/>market_snapshots<br/>PK (coin_id, snapshot_date)")]
    C1 -->|"invalid: error + original bytes"| D
    C1 -.->|"commit offsets<br/>AFTER the DB write"| T
    UI["Kafka UI :8085"] -.-> K
```

| File | Role |
|---|---|
| `docker-compose.yml` | Kafka 4.3.2 (KRaft, no ZooKeeper), one-shot `kafka-init` that creates the topics, Kafka UI on 8085 |
| `src/streaming/config.py` | `StreamingSettings`: broker, topics, group id, batch size/timeout (see [Configuration](#configuration)) |
| `src/streaming/schemas.py` | Message contract: `Envelope` (event_id, event_type, schema_version, produced_at, source) + `MarketTick` payload |
| `src/streaming/producer.py` | `publish_rows(rows)` - validate, key by slug, count delivery reports, flush |
| `src/streaming/consumer.py` | Micro-batching consumer, DLQ, manual commits, graceful shutdown |
| `src/streaming/admin.py` | Idempotent topic creation from Python |

### Message format

```json
{
  "event_id": "0b9c1c1e-6f6a-4c55-9d43-6a1f5f0b8b8e",
  "event_type": "market.tick",
  "schema_version": 1,
  "produced_at": "2026-11-26T16:34:20Z",
  "source": "csv:2026-11-26.csv",
  "payload": {"rank": 1, "name": "Bitcoin", "symbol": "BTC", "slug": "bitcoin",
              "price": 60407.48, "change_1h": 0.265, "...": "...",
              "scraped_at": "2026-11-26T16:34:14Z"}
}
```

Key = `bitcoin` (bytes). Headers: `event_type`, `schema_version`.

## Delivery semantics

**Producer side.** `enable.idempotence=true` + `acks=all`: the broker gives the producer
an id and tracks a sequence number per partition, so a retry after a timeout cannot
create a duplicate or change the order. `produce()` is asynchronous; the result arrives
in a delivery-report callback. `publish_rows()` counts those reports and calls
`flush(timeout)`, so its return value is "messages the broker confirmed", and the CLI
exits non-zero if anything was not confirmed.

**Consumer side: at-least-once + idempotent sink = effectively-once.**

```
poll batch → validate → clean → load (1 SQLite transaction) → DLQ (wait for ack) → commit offsets
```

* Offsets are committed **only after** the SQLite transaction committed. If the process
  dies before the commit, Kafka redelivers the batch → nothing is lost (*at-least-once*).
* A redelivered batch is written again, but `market_snapshots` has
  `PRIMARY KEY (coin_id, snapshot_date)` and the loader upserts, so the second write
  replaces the row with the same values. The row count does not change → the *result*
  is exactly-once, which is called *effectively-once*.
* Auto-commit is off because it commits on a timer, possibly **before** the DB write:
  a crash in between would lose the batch (*at-most-once*).
* A failing DB write is retried (3×, exponential backoff, only for
  `OperationalError` such as "database is locked"). If it still fails, the consumer
  closes **without committing** and exits non-zero. After a restart the batch comes back.

**Dead-letter queue.** A message that is not JSON, has an unknown `schema_version`, or
fails validation (empty slug, price ≤ 0, ...) cannot get better by retrying. It is
published to `coingecko.market.dlq` with the error, the source topic/partition/offset
and the original bytes, and its offset is committed with the rest of the batch. So one
bad message never blocks its partition. If the DLQ publish itself fails, the batch is
not committed (the bad message is not lost either).

## Why the key is the coin slug

Kafka chooses the partition as `hash(key) % partitions`. Same key → same partition, and
Kafka guarantees order **only inside a partition**. With `key = slug`:

* every tick of `bitcoin` is in one partition, in production order, and is read by one
  consumer of the group at a time → per-coin ordering;
* 300 different coins spread evenly across 3 partitions → up to 3 consumers in parallel.

Without a key (round-robin), two snapshots of the same coin could be loaded by two
consumers in the wrong order.

## Micro-batching

The consumer flushes a batch when it has `batch_size` messages (default 100) **or** its
first message is `batch_timeout_s` old (default 5 s). One transaction and one offset commit
per batch instead of per message gives much higher throughput; the timeout bounds the
latency when traffic is low. `cleaner.clean()` deduplicates by slug, so the consumer
cleans each scrape (`scraped_at`) separately - otherwise a batch with two days of the
same coin would drop one day.

## Configuration

`StreamingSettings.from_env()` (used by the producer, consumer and admin CLIs) builds the
settings in this order, last one wins:

1. defaults from the central settings `src/config.py`, i.e. `CG_KAFKA__*` environment
   variables or `.env`, else the built-in defaults;
2. the short `KAFKA_*` names, which override them;
3. consumer CLI flags `--batch-size`, `--batch-timeout`, `--bootstrap-servers`.

| Setting | Central variable | Override | Default |
|---|---|---|---|
| broker | `CG_KAFKA__BOOTSTRAP_SERVERS` | `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` |
| raw topic | `CG_KAFKA__RAW_TOPIC` | `KAFKA_RAW_TOPIC` | `coingecko.market.raw` |
| DLQ topic | `CG_KAFKA__DLQ_TOPIC` | `KAFKA_DLQ_TOPIC` | `coingecko.market.dlq` |
| group id | `CG_KAFKA__GROUP_ID` | `KAFKA_GROUP_ID` | `sqlite-loader` |
| batch size | `CG_KAFKA__BATCH_SIZE` | `KAFKA_BATCH_SIZE` | `100` |
| batch timeout | `CG_KAFKA__BATCH_TIMEOUT_S` | `KAFKA_BATCH_TIMEOUT_S` | `5.0` s |
| client id | none | `KAFKA_CLIENT_ID` | `coingecko-pipeline` |
| producer flush timeout | none | `KAFKA_FLUSH_TIMEOUT_S` | `30.0` s |

(The `StreamingSettings` dataclass itself has `batch_size=500`; that value applies only
when the class is built directly or `from_env()` is given an explicit mapping, as the
tests do. The CLIs get 100 from the central settings.)

## Graceful shutdown

SIGINT (Ctrl+C) and SIGTERM (`docker stop`, Airflow killing a task) only set a flag.
The loop then finishes the batch already in memory, writes it, commits, and calls
`close()` so the group rebalances immediately. `consume()` is called with a 1 s timeout
because it does not react to signals while blocked.

## How to run

Prerequisites: Docker Desktop running with WSL integration; the venv with
`pip install -r requirements-streaming.txt` (confluent-kafka 2.16.2).

```bash
# 1. Start Kafka, create topics, start the UI
docker compose up -d
docker compose ps                      # kafka: healthy, kafka-init: exited (0)
docker compose logs kafka-init         # shows both topics described

# 2. (optional, already done by kafka-init) idempotent topic creation from Python
venv/bin/python -m src.streaming.admin

# 3. Publish one day of data (replay the raw CSV) - or --scrape for a live scrape
venv/bin/python -m src.streaming.producer --from-csv data/raw/2026-11-26.csv

# 4. Consume into SQLite; stop after 10 s without messages
venv/bin/python -m src.streaming.consumer --idle-timeout 10 --db data/output.db

# 5. Look at it
#    Kafka UI: http://localhost:8085  -> Topics -> coingecko.market.raw -> Messages
#              Consumers -> sqlite-loader -> lag per partition = 0
sqlite3 data/output.db "SELECT snapshot_date, COUNT(*) FROM market_snapshots GROUP BY 1;"

# 6. Demo effectively-once: publish the same file again and consume -> row count unchanged
venv/bin/python -m src.streaming.producer --from-csv data/raw/2026-11-26.csv
venv/bin/python -m src.streaming.consumer --idle-timeout 10

# 7. Demo the DLQ: send garbage by hand, consume, see it in coingecko.market.dlq
docker exec -i coingecko-kafka /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server kafka:29092 --topic coingecko.market.raw <<< 'not json'
venv/bin/python -m src.streaming.consumer --idle-timeout 5

docker compose down        # keep data;  docker compose down -v  to wipe the volume
```

From another container (e.g. Airflow in Docker) use `CG_KAFKA__BOOTSTRAP_SERVERS=kafka:29092`
(or `KAFKA_BOOTSTRAP_SERVERS`)
and attach it to the external network `coingecko-net`. The broker has two listeners
because a client connects to the address the broker *advertises*: `localhost:9092` for
the host, `kafka:29092` inside the Docker network.

Tests (no broker needed, fakes only): `venv/bin/python -m pytest tests/streaming -q`.
The streaming layer has been verified only with these in-memory fakes; a live run needs
Docker as shown above.

## Likely defense questions

**1. Why Kafka if Airflow already runs the pipeline daily?**
Airflow schedules *batches*; Kafka decouples *producers from consumers in time*. The
scraper publishes and is done; the loader can be down, slow or scaled to 3 instances, and
it catches up from the retained log. The same events can feed more consumers later
(alerts, a dashboard) without touching the scraper. Raw events are kept 7 days, so a new
database can be rebuilt by replaying (reset the group offset to earliest).

**2. Is this exactly-once?**
Not in the Kafka-transactions sense: Kafka transactions cannot include an external
SQLite write. It is at-least-once delivery plus an idempotent write (upsert on
`(coin_id, snapshot_date)`), so duplicates are possible on the wire but impossible in the
table: effectively-once. Test: `test_reprocessing_same_batch_keeps_row_count`.

**3. What happens if the consumer crashes after the DB write but before the commit?**
The committed offset is still the old one, so the batch is redelivered and written
again. The upsert replaces identical rows; the count is unchanged. Nothing is lost,
nothing is duplicated.

**4. Why 3 partitions? Can you have 5 consumers?**
Partitions are the unit of parallelism: in a group, each partition is read by exactly
one consumer. 3 partitions → at most 3 active consumers; a 4th and 5th would stay idle
as hot standbys. 3 is enough for 300 rows per scrape and leaves room to scale; partitions
can be added later but never removed, and adding them changes key → partition mapping.

**5. Why the DLQ instead of just logging and skipping bad messages?**
Logging loses the data; crashing blocks the partition forever (the same poison message
comes back after every restart). The DLQ keeps the original bytes, the error and the
source offset, so the message can be inspected, fixed and re-published, while the good
messages keep flowing.

**6. Why is ordering per coin enough, not global ordering?**
Each coin's rows are independent; the only thing that must not happen is an older
snapshot of a coin overwriting a newer one. Keying by slug guarantees per-coin order.
Global order would require one partition = no parallelism.

**7. What does `acks=all` + idempotence protect against?**
`acks=all`: a write counts only when all in-sync replicas have it, so a broker crash right
after the ack loses nothing. Idempotence: if the ack is lost and the producer retries,
the broker recognises the sequence number and does not store the message twice.

**8. Why KRaft and not ZooKeeper?**
Kafka 4.x removed ZooKeeper; metadata is stored in an internal Raft log managed by
controller nodes. One process less to run and monitor. Here one node is both broker and
controller (`KAFKA_PROCESS_ROLES=broker,controller`), which is fine for development.
