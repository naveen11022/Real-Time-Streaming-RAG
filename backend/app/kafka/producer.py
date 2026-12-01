from __future__ import annotations

import asyncio
import json
from abc import ABC, abstractmethod
from typing import Any

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from app.core.config import Settings, get_settings
from app.core.logging import get_logger

logger = get_logger(__name__)


class BaseEventProducer(ABC):
    @abstractmethod
    async def publish(
        self, topic: str, key: str, value: dict[str, Any]
    ) -> None: ...

    @abstractmethod
    async def close(self) -> None: ...


class KafkaEventProducer(BaseEventProducer):
    """Idempotent Confluent Kafka producer with per-document partition key ordering."""

    def __init__(self, settings: Settings | None = None) -> None:
        self._settings = settings or get_settings()
        self._producer = Producer(
            {
                "bootstrap.servers": self._settings.kafka_bootstrap_servers,
                "acks": "all",
                "enable.idempotence": True,
                "retries": 5,
                "retry.backoff.ms": 200,
                "linger.ms": 5,
            }
        )

    def _produce_sync(self, topic: str, key: str, value: dict[str, Any]) -> None:
        delivery_error: list[Any] = []

        def _on_delivery(err, msg) -> None:
            if err is not None:
                delivery_error.append(err)

        payload_bytes = json.dumps(value, default=str).encode("utf-8")
        self._producer.produce(
            topic=topic,
            key=key.encode("utf-8"),
            value=payload_bytes,
            on_delivery=_on_delivery,
        )
        remaining = self._producer.flush(timeout=15.0)
        if remaining > 0:
            raise TimeoutError(
                f"Kafka flush timed out with {remaining} message(s) pending for topic {topic}"
            )
        if delivery_error:
            raise RuntimeError(f"Kafka delivery failed: {delivery_error[0]}")

    async def publish(self, topic: str, key: str, value: dict[str, Any]) -> None:
        await asyncio.to_thread(self._produce_sync, topic, key, value)
        logger.info(
            "Published event to Kafka",
            extra={
                "extra_fields": {
                    "topic": topic,
                    "partition_key": key,
                    "event_id": value.get("event_id"),
                    "event_type": value.get("event_type"),
                }
            },
        )

    async def close(self) -> None:
        await asyncio.to_thread(self._producer.flush, 5.0)


def ensure_kafka_topics(settings: Settings | None = None) -> None:
    """Create required Kafka topics idempotently if they do not exist yet."""
    cfg = settings or get_settings()
    admin = AdminClient({"bootstrap.servers": cfg.kafka_bootstrap_servers})
    topics = [
        cfg.kafka_topic_document_events,
        cfg.kafka_topic_document_processing,
        cfg.kafka_topic_document_indexed,
        cfg.kafka_topic_document_failed,
        cfg.kafka_topic_document_dlq,
    ]
    existing = set(admin.list_topics(timeout=10.0).topics.keys())
    to_create = [
        NewTopic(topic, num_partitions=3, replication_factor=1)
        for topic in topics
        if topic not in existing
    ]
    if not to_create:
        return
    futures = admin.create_topics(to_create)
    for topic_name, fut in futures.items():
        try:
            fut.result(timeout=10.0)
            logger.info(
                "Created Kafka topic", extra={"extra_fields": {"topic": topic_name}}
            )
        except Exception as exc:
            # TopicAlreadyExistsError is benign in concurrent startup
            logger.warning(f"Topic creation note for {topic_name}: {exc}")
