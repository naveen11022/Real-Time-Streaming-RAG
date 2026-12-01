from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from confluent_kafka import Consumer, KafkaError, KafkaException, Message

from app.core.config import Settings, get_settings
from app.core.logging import get_logger

logger = get_logger(__name__)


@dataclass(slots=True)
class ConsumedKafkaMessage:
    topic: str
    partition: int
    offset: int
    key: str | None
    value: dict[str, Any]
    raw_message: Message


class KafkaEventConsumer:
    """Manual-commit Confluent Kafka consumer ensuring at-least-once semantics."""

    def __init__(
        self,
        topics: list[str] | None = None,
        group_id: str | None = None,
        settings: Settings | None = None,
    ) -> None:
        self._settings = settings or get_settings()
        self._topics = topics or [self._settings.kafka_topic_document_events]
        self._group_id = group_id or self._settings.kafka_consumer_group
        self._consumer = Consumer(
            {
                "bootstrap.servers": self._settings.kafka_bootstrap_servers,
                "group.id": self._group_id,
                "auto.offset.reset": self._settings.kafka_auto_offset_reset,
                "enable.auto.commit": False,
                "session.timeout.ms": 30000,
                "max.poll.interval.ms": 300000,
            }
        )
        self._subscribed = False

    def subscribe(self) -> None:
        if not self._subscribed:
            self._consumer.subscribe(self._topics)
            self._subscribed = True
            logger.info(
                "Subscribed Kafka consumer",
                extra={
                    "extra_fields": {
                        "topics": self._topics,
                        "group_id": self._group_id,
                    }
                },
            )

    def poll_once(self, timeout: float = 1.0) -> ConsumedKafkaMessage | None:
        self.subscribe()
        msg = self._consumer.poll(timeout=timeout)
        if msg is None:
            return None
        if msg.error():
            err = msg.error()
            if err.code() == KafkaError._PARTITION_EOF:
                return None
            raise KafkaException(err)

        raw_key = msg.key().decode("utf-8") if msg.key() else None
        raw_val = msg.value().decode("utf-8") if msg.value() else "{}"
        parsed = json.loads(raw_val)
        return ConsumedKafkaMessage(
            topic=msg.topic(),
            partition=msg.partition(),
            offset=msg.offset(),
            key=raw_key,
            value=parsed,
            raw_message=msg,
        )

    def commit(self, consumed: ConsumedKafkaMessage) -> None:
        self._consumer.commit(message=consumed.raw_message, asynchronous=False)

    def close(self) -> None:
        try:
            self._consumer.close()
        except Exception:
            pass
