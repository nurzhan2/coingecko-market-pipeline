"""Idempotent topic creation: ``python -m src.streaming.admin``.

Why create topics explicitly (and disable auto-create on the broker): an auto-created
topic gets broker defaults (1 partition, default retention). The partition count is the
upper bound on consumer parallelism and cannot be lowered later, so it is a design
decision that belongs in code, not an accident of whoever writes first.

* coingecko.market.raw - 3 partitions (up to 3 parallel consumers), 7-day retention:
  long enough to replay a week of events into a fresh database.
* coingecko.market.dlq - 1 partition (low volume, a human reads it in order),
  30-day retention: time to investigate and replay fixed messages.

Running it twice is safe: existing topics are reported and left untouched.
"""

from __future__ import annotations

import argparse
import dataclasses
import logging
import sys
from collections.abc import Sequence
from dataclasses import dataclass

from src.streaming.config import StreamingSettings

log = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class TopicSpec:
    name: str
    partitions: int
    replication_factor: int
    config: dict[str, str]


def topic_specs(settings: StreamingSettings) -> list[TopicSpec]:
    return [
        TopicSpec(
            settings.raw_topic,
            settings.raw_partitions,
            settings.replication_factor,
            {"retention.ms": str(settings.raw_retention_ms), "cleanup.policy": "delete"},
        ),
        TopicSpec(
            settings.dlq_topic,
            settings.dlq_partitions,
            settings.replication_factor,
            {"retention.ms": str(settings.dlq_retention_ms), "cleanup.policy": "delete"},
        ),
    ]


def ensure_topics(settings: StreamingSettings, timeout_s: float = 15.0) -> dict[str, str]:
    """Create missing topics. Returns {topic: "created" | "exists"}; raises on real errors."""
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient(settings.admin_config())
    specs = topic_specs(settings)
    existing = admin.list_topics(timeout=timeout_s).topics  # also fails fast if broker is down

    status: dict[str, str] = {}
    to_create = []
    for spec in specs:
        if spec.name in existing:
            partitions = len(existing[spec.name].partitions)
            if partitions != spec.partitions:
                log.warning(
                    "%s exists with %d partitions (wanted %d)",
                    spec.name,
                    partitions,
                    spec.partitions,
                )
            status[spec.name] = "exists"
        else:
            to_create.append(
                NewTopic(
                    spec.name,
                    num_partitions=spec.partitions,
                    replication_factor=spec.replication_factor,
                    config=spec.config,
                )
            )

    if to_create:
        futures = admin.create_topics(
            to_create, operation_timeout=timeout_s, request_timeout=timeout_s
        )
        for name, future in futures.items():
            try:
                future.result()
                status[name] = "created"
            except KafkaException as exc:
                # Another process (e.g. the compose topic-init service) won the race: fine.
                if exc.args and exc.args[0].code() == KafkaError.TOPIC_ALREADY_EXISTS:
                    status[name] = "exists"
                else:
                    raise
    for name, state in status.items():
        log.info("topic %s: %s", name, state)
    return status


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    p = argparse.ArgumentParser(
        prog="python -m src.streaming.admin", description="Create Kafka topics (idempotent)."
    )
    p.add_argument("--bootstrap-servers", help="override KAFKA_BOOTSTRAP_SERVERS")
    args = p.parse_args(argv)
    settings = StreamingSettings.from_env()
    if args.bootstrap_servers:
        settings = dataclasses.replace(settings, bootstrap_servers=args.bootstrap_servers)
    ensure_topics(settings)
    return 0


if __name__ == "__main__":
    sys.exit(main())
