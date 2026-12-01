from __future__ import annotations

import asyncio
import signal
import uuid
from datetime import datetime, timezone

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings, get_settings
from app.core.logging import configure_logging, get_logger
from app.database.session import close_db_engine, get_session_factory, init_db_engine
from app.embeddings.provider import get_embedding_provider
from app.kafka.consumer import ConsumedKafkaMessage, KafkaEventConsumer
from app.kafka.producer import (
    BaseEventProducer,
    KafkaEventProducer,
    ensure_kafka_topics,
)
from app.models.documents import DocumentVersion, VersionStatus
from app.models.events import EventStatus, IngestionEvent, JobStatus, ProcessingJob
from app.schemas.events import KafkaEventEnvelope
from app.services.cache import RedisCacheService
from app.services.indexing import IncrementalIndexingService
from app.vectorstore.qdrant_store import QdrantVectorStore
from app.workers.outbox_relay import OutboxRelayService

logger = get_logger(__name__)


class IngestionWorkerRunner:
    """Kafka ingestion worker with exponential retry, failure events, DLQ, and graceful shutdown."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        indexing_service: IncrementalIndexingService,
        producer: BaseEventProducer,
        consumer: KafkaEventConsumer | None = None,
        settings: Settings | None = None,
    ) -> None:
        self._settings = settings or get_settings()
        self._session_factory = session_factory
        self._indexing = indexing_service
        self._producer = producer
        self._consumer = consumer
        self._outbox_relay = OutboxRelayService(producer=producer, settings=self._settings)
        self._stop_event = asyncio.Event()

    def request_shutdown(self) -> None:
        logger.info("Shutdown requested for ingestion worker")
        self._stop_event.set()

    async def process_envelope_with_retry(
        self,
        envelope: KafkaEventEnvelope,
        topic: str | None = None,
        partition: int | None = None,
        offset: int | None = None,
    ) -> str:
        """Process a single event with exponential backoff retries and DLQ routing on exhaustion."""
        max_retries = self._settings.worker_max_retries
        base_delay = self._settings.worker_retry_base_delay_seconds

        for attempt in range(0, max_retries + 1):
            envelope.retry_count = attempt
            try:
                async with self._session_factory() as session:
                    outcome = await self._indexing.process_event(
                        session=session,
                        envelope=envelope,
                        topic=topic,
                        partition=partition,
                        offset=offset,
                    )
                    return outcome.status
            except Exception as exc:
                err_msg = str(exc)
                logger.warning(
                    "Worker attempt failed",
                    extra={
                        "extra_fields": {
                            "event_id": envelope.event_id,
                            "document_id": envelope.document_id,
                            "attempt": attempt + 1,
                            "max_attempts": max_retries + 1,
                            "error": err_msg,
                        }
                    },
                )
                await self._record_failure_attempt(
                    envelope=envelope,
                    error_message=err_msg,
                    attempt=attempt,
                    is_final=(attempt >= max_retries),
                    topic=topic or self._settings.kafka_topic_document_events,
                )

                # Emit failure notification to document-failed topic
                fail_envelope = KafkaEventEnvelope(
                    event_id=str(uuid.uuid4()),
                    event_type=(
                        "DOCUMENT_FAILED" if attempt >= max_retries else "RETRY_SCHEDULED"
                    ),
                    document_id=envelope.document_id,
                    version=envelope.version,
                    timestamp=datetime.now(timezone.utc),
                    retry_count=attempt + 1,
                    payload={
                        "original_event_id": envelope.event_id,
                        "error": err_msg[:1000],
                        "attempt": attempt + 1,
                        "max_attempts": max_retries + 1,
                    },
                )
                try:
                    await self._producer.publish(
                        topic=self._settings.kafka_topic_document_failed,
                        key=envelope.document_id,
                        value=fail_envelope.model_dump(mode="json"),
                    )
                except Exception:
                    pass

                if attempt >= max_retries:
                    # Route original envelope + error context to Dead Letter Queue
                    dlq_envelope = KafkaEventEnvelope(
                        event_id=envelope.event_id,
                        event_type="DOCUMENT_DLQ",
                        document_id=envelope.document_id,
                        version=envelope.version,
                        timestamp=datetime.now(timezone.utc),
                        retry_count=attempt + 1,
                        payload={
                            "original_event_type": envelope.event_type,
                            "original_payload": envelope.payload,
                            "error": err_msg[:2000],
                            "failed_at": datetime.now(timezone.utc).isoformat(),
                        },
                    )
                    await self._producer.publish(
                        topic=self._settings.kafka_topic_document_dlq,
                        key=envelope.document_id,
                        value=dlq_envelope.model_dump(mode="json"),
                    )
                    logger.error(
                        "Routed failed event to DLQ after exhausting retries",
                        extra={
                            "extra_fields": {
                                "event_id": envelope.event_id,
                                "document_id": envelope.document_id,
                            }
                        },
                    )
                    return EventStatus.DLQ.value

                delay = base_delay * (2**attempt)
                await asyncio.sleep(delay)

        return EventStatus.FAILED.value

    async def _record_failure_attempt(
        self,
        envelope: KafkaEventEnvelope,
        error_message: str,
        attempt: int,
        is_final: bool,
        topic: str,
    ) -> None:
        from sqlalchemy import select

        now = datetime.now(timezone.utc)
        async with self._session_factory() as session:
            evt = (
                await session.execute(
                    select(IngestionEvent).where(
                        IngestionEvent.event_id == envelope.event_id
                    )
                )
            ).scalar_one_or_none()
            if evt is None:
                doc_uuid_str = envelope.payload.get("document_uuid")
                job_uuid_str = envelope.payload.get("job_id")
                evt = IngestionEvent(
                    event_id=envelope.event_id,
                    event_type=envelope.event_type,
                    document_id=uuid.UUID(doc_uuid_str) if doc_uuid_str else None,
                    version_number=envelope.version,
                    job_id=uuid.UUID(job_uuid_str) if job_uuid_str else None,
                    topic=topic,
                    status=(
                        EventStatus.DLQ.value if is_final else EventStatus.FAILED.value
                    ),
                    retry_count=attempt + 1,
                    payload_json=envelope.payload,
                    error_message=error_message[:2000],
                    received_at=now,
                    processed_at=now if is_final else None,
                )
                session.add(evt)
            else:
                evt.status = (
                    EventStatus.DLQ.value if is_final else EventStatus.FAILED.value
                )
                evt.retry_count = attempt + 1
                evt.error_message = error_message[:2000]
                evt.processed_at = now if is_final else None

            job_id_str = envelope.payload.get("job_id")
            if job_id_str:
                job = await session.get(ProcessingJob, uuid.UUID(job_id_str))
                if job is not None:
                    job.status = (
                        JobStatus.DLQ.value if is_final else JobStatus.FAILED.value
                    )
                    job.error_message = error_message[:2000]
                    if is_final:
                        job.completed_at = now

            if is_final:
                version_id_str = envelope.payload.get("version_id")
                if version_id_str:
                    ver = await session.get(
                        DocumentVersion, uuid.UUID(version_id_str)
                    )
                    if ver is not None and ver.status != VersionStatus.ACTIVE.value:
                        ver.status = VersionStatus.FAILED.value
                        ver.error_message = error_message[:2000]

            await session.commit()

    async def _outbox_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                async with self._session_factory() as session:
                    await self._outbox_relay.dispatch_pending_batch(session)
            except Exception as exc:
                logger.error(f"Outbox relay cycle error: {exc}")
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(),
                    timeout=self._settings.outbox_poll_interval_seconds,
                )
            except asyncio.TimeoutError:
                pass

    async def _consumer_loop(self) -> None:
        if self._consumer is None:
            raise RuntimeError("KafkaEventConsumer is required for consumer loop.")

        while not self._stop_event.is_set():
            consumed: ConsumedKafkaMessage | None = await asyncio.to_thread(
                self._consumer.poll_once, 1.0
            )
            if consumed is None:
                continue

            try:
                envelope = KafkaEventEnvelope.model_validate(consumed.value)
            except Exception as exc:
                logger.error(
                    "Invalid event payload; routing to DLQ",
                    extra={"extra_fields": {"error": str(exc), "raw": consumed.value}},
                )
                await self._producer.publish(
                    topic=self._settings.kafka_topic_document_dlq,
                    key=consumed.key or "unknown",
                    value={"raw": consumed.value, "validation_error": str(exc)},
                )
                await asyncio.to_thread(self._consumer.commit, consumed)
                continue

            await self.process_envelope_with_retry(
                envelope=envelope,
                topic=consumed.topic,
                partition=consumed.partition,
                offset=consumed.offset,
            )
            await asyncio.to_thread(self._consumer.commit, consumed)

    async def run(self) -> None:
        await asyncio.to_thread(ensure_kafka_topics, self._settings)
        outbox_task = asyncio.create_task(self._outbox_loop())
        try:
            await self._consumer_loop()
        finally:
            self._stop_event.set()
            await outbox_task
            if self._consumer is not None:
                self._consumer.close()
            await self._producer.close()


async def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    init_db_engine(settings)

    embedding_provider = get_embedding_provider(settings.embedding_model_name)
    vector_store = QdrantVectorStore(
        dimension=embedding_provider.dimension, settings=settings
    )
    vector_store.ensure_collection()
    cache_service = RedisCacheService(settings=settings)
    producer = KafkaEventProducer(settings=settings)
    consumer = KafkaEventConsumer(settings=settings)

    indexing_service = IncrementalIndexingService(
        embedding_provider=embedding_provider,
        vector_store=vector_store,
        cache_service=cache_service,
        producer=producer,
        settings=settings,
    )
    runner = IngestionWorkerRunner(
        session_factory=get_session_factory(),
        indexing_service=indexing_service,
        producer=producer,
        consumer=consumer,
        settings=settings,
    )

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, runner.request_shutdown)
        except NotImplementedError:
            # Windows event loops do not support add_signal_handler
            signal.signal(sig, lambda *_: runner.request_shutdown())

    logger.info("Starting Real-Time Streaming RAG Ingestion Worker")
    try:
        await runner.run()
    finally:
        await cache_service.close()
        await close_db_engine()


if __name__ == "__main__":
    asyncio.run(main())
