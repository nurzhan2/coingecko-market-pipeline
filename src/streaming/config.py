"""Streaming settings, read from environment variables.

Why a frozen dataclass and not scattered constants: every Kafka knob (broker address,
topic names, batch size...) lives in one typed object that is built once and passed
around, so tests can construct their own settings without touching ``os.environ``.

Environment variables (all optional, defaults suit ``docker compose up`` on localhost):

    KAFKA_BOOTSTRAP_SERVERS   localhost:9092      (inside Docker: kafka:29092)
    KAFKA_RAW_TOPIC           coingecko.market.raw
    KAFKA_DLQ_TOPIC           coingecko.market.dlq
    KAFKA_GROUP_ID            sqlite-loader
    KAFKA_BATCH_SIZE          100 (CG_KAFKA__BATCH_SIZE)  messages per micro-batch
    KAFKA_BATCH_TIMEOUT_S     5.0                 max seconds to wait for a batch to fill
    KAFKA_FLUSH_TIMEOUT_S     30.0                max seconds producer.flush() may block
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

DAY_MS = 24 * 60 * 60 * 1000


@dataclass(frozen=True, slots=True)
class StreamingSettings:
    bootstrap_servers: str = "localhost:9092"
    raw_topic: str = "coingecko.market.raw"
    dlq_topic: str = "coingecko.market.dlq"
    group_id: str = "sqlite-loader"
    client_id: str = "coingecko-pipeline"

    # Consumer micro-batching: flush a batch when it has `batch_size` messages
    # OR when `batch_timeout_s` seconds passed since its first message - whichever first.
    batch_size: int = 500
    batch_timeout_s: float = 5.0
    # consume() is a blocking C call that does not react to Ctrl+C while waiting,
    # so we poll in short slices and check the shutdown flag between them.
    poll_timeout_s: float = 1.0

    flush_timeout_s: float = 30.0

    # Topic layout (used by admin.py and mirrored in docker-compose.yml topic-init).
    raw_partitions: int = 3
    dlq_partitions: int = 1
    replication_factor: int = 1  # single broker; production clusters use 3
    raw_retention_ms: int = 7 * DAY_MS  # raw events are replayable for a week
    dlq_retention_ms: int = 30 * DAY_MS  # bad messages kept longer for investigation

    def __post_init__(self) -> None:
        if self.batch_size <= 0:
            raise ValueError("batch_size must be > 0")
        if self.batch_timeout_s <= 0 or self.poll_timeout_s <= 0:
            raise ValueError("timeouts must be > 0")
        if self.raw_topic == self.dlq_topic:
            raise ValueError("raw and DLQ topics must differ")

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> StreamingSettings:
        if env is None:
            # Real process: defaults come from the central Settings (CG_KAFKA__* / .env),
            # the short KAFKA_* names below still override them.
            from src.config import get_settings

            k = get_settings().kafka
            env, defaults = (
                os.environ,
                cls(
                    bootstrap_servers=k.bootstrap_servers,
                    raw_topic=k.raw_topic,
                    dlq_topic=k.dlq_topic,
                    group_id=k.group_id,
                    batch_size=k.batch_size,
                    batch_timeout_s=k.batch_timeout_s,
                ),
            )
        else:
            defaults = cls()
        return cls(
            bootstrap_servers=env.get("KAFKA_BOOTSTRAP_SERVERS", defaults.bootstrap_servers),
            raw_topic=env.get("KAFKA_RAW_TOPIC", defaults.raw_topic),
            dlq_topic=env.get("KAFKA_DLQ_TOPIC", defaults.dlq_topic),
            group_id=env.get("KAFKA_GROUP_ID", defaults.group_id),
            client_id=env.get("KAFKA_CLIENT_ID", defaults.client_id),
            batch_size=int(env.get("KAFKA_BATCH_SIZE", defaults.batch_size)),
            batch_timeout_s=float(env.get("KAFKA_BATCH_TIMEOUT_S", defaults.batch_timeout_s)),
            flush_timeout_s=float(env.get("KAFKA_FLUSH_TIMEOUT_S", defaults.flush_timeout_s)),
        )

    # --- client configs (librdkafka property names) ------------------------------

    def producer_config(self) -> dict[str, Any]:
        return {
            "bootstrap.servers": self.bootstrap_servers,
            "client.id": f"{self.client_id}-producer",
            # Idempotent producer: the broker de-duplicates retries using a producer id
            # + per-partition sequence numbers, so a network retry can never write the
            # same message twice or reorder messages within a partition.
            "enable.idempotence": True,
            # acks=all: the write is confirmed only once every in-sync replica has it
            # (required by idempotence; with 1 broker it is the leader only).
            "acks": "all",
            # Compress whole batches; JSON compresses very well, saves network + disk.
            "compression.type": "zstd",
            # Wait up to 20 ms to fill a batch: slightly higher latency, far fewer requests.
            "linger.ms": 20,
            # Total time a message may spend retrying before it is reported as failed.
            "delivery.timeout.ms": 30_000,
        }

    def consumer_config(self) -> dict[str, Any]:
        return {
            "bootstrap.servers": self.bootstrap_servers,
            "client.id": f"{self.client_id}-consumer",
            "group.id": self.group_id,
            # We commit offsets ourselves, and only after SQLite has the data.
            # Auto-commit would commit on a timer, possibly BEFORE the DB write -> data loss.
            "enable.auto.commit": False,
            # A brand-new group (no committed offsets) starts from the oldest retained
            # event, so nothing published before the consumer first started is skipped.
            "auto.offset.reset": "earliest",
            # Cooperative rebalancing: adding a consumer does not stop the whole group.
            "partition.assignment.strategy": "cooperative-sticky",
        }

    def admin_config(self) -> dict[str, Any]:
        return {"bootstrap.servers": self.bootstrap_servers, "client.id": f"{self.client_id}-admin"}
