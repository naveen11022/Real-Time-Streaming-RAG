from __future__ import annotations

import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import delete, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings, get_settings
from app.core.logging import get_logger
from app.embeddings.provider import BaseEmbeddingProvider
from app.ingestion.chunker import ChunkItem, DocumentChunker
from app.ingestion.pdf_extractor import PDFExtractor
from app.kafka.producer import BaseEventProducer
from app.models.documents import (
    Document,
    DocumentChunk,
    DocumentVersion,
    VersionStatus,
)
from app.models.events import (
    EventStatus,
    IngestionEvent,
    JobStatus,
    OutboxEvent,
    OutboxStatus,
    ProcessingJob,
)
from app.schemas.events import KafkaEventEnvelope
from app.services.cache import RedisCacheService
from app.temporal.engine import ensure_utc
from app.vectorstore.qdrant_store import QdrantVectorStore, VectorChunkRecord, dt_to_ts

logger = get_logger(__name__)


@dataclass(slots=True)
class IndexingOutcome:
    event_id: str
    document_id: str
    version: int
    status: str
    duplicate_skipped: bool = False
    total_chunks: int = 0
    embedded_chunks: int = 0
    reused_chunks: int = 0
    deactivated_chunks: int = 0
    latency_ms: float = 0.0
    embedding_latency_ms: float = 0.0


class IncrementalIndexingService:
    """Processes Kafka document events idempotently with incremental embeddings & atomic activation."""

    def __init__(
        self,
        embedding_provider: BaseEmbeddingProvider,
        vector_store: QdrantVectorStore,
        cache_service: RedisCacheService | None = None,
        producer: BaseEventProducer | None = None,
        settings: Settings | None = None,
    ) -> None:
        self._settings = settings or get_settings()
        self._embeddings = embedding_provider
        self._vector_store = vector_store
        self._cache = cache_service
        self._producer = producer
        self._extractor = PDFExtractor()
        self._chunker = DocumentChunker(
            chunk_size=self._settings.chunk_size,
            chunk_overlap=self._settings.chunk_overlap,
        )

    async def _emit_stage_event(
        self,
        topic: str,
        event_type: str,
        doc_key: str,
        version: int,
        payload: dict[str, Any],
    ) -> None:
        if self._producer is None:
            return
        envelope = KafkaEventEnvelope(
            event_id=str(uuid.uuid4()),
            event_type=event_type,
            document_id=doc_key,
            version=version,
            timestamp=datetime.now(timezone.utc),
            payload=payload,
        )
        try:
            await self._producer.publish(
                topic=topic,
                key=doc_key,
                value=envelope.model_dump(mode="json"),
            )
        except Exception as exc:
            logger.warning(f"Failed to emit progress event {event_type}: {exc}")

    async def process_event(
        self,
        session: AsyncSession,
        envelope: KafkaEventEnvelope,
        topic: str | None = None,
        partition: int | None = None,
        offset: int | None = None,
    ) -> IndexingOutcome:
        started_perf = time.perf_counter()
        now = datetime.now(timezone.utc)
        target_topic = topic or self._settings.kafka_topic_document_events

        # 1. Idempotent event deduplication check
        existing_evt_res = await session.execute(
            select(IngestionEvent).where(IngestionEvent.event_id == envelope.event_id)
        )
        ingestion_event = existing_evt_res.scalar_one_or_none()
        if (
            ingestion_event is not None
            and ingestion_event.status == EventStatus.COMPLETED.value
        ):
            logger.info(
                "Skipping duplicate already-completed Kafka event",
                extra={"extra_fields": {"event_id": envelope.event_id}},
            )
            return IndexingOutcome(
                event_id=envelope.event_id,
                document_id=envelope.document_id,
                version=envelope.version,
                status=EventStatus.DUPLICATE_SKIPPED.value,
                duplicate_skipped=True,
            )

        doc_uuid_str = envelope.payload.get("document_uuid")
        version_id_str = envelope.payload.get("version_id")
        job_id_str = envelope.payload.get("job_id")
        doc_uuid = uuid.UUID(doc_uuid_str) if doc_uuid_str else None
        version_uuid = uuid.UUID(version_id_str) if version_id_str else None
        job_uuid = uuid.UUID(job_id_str) if job_id_str else None

        if ingestion_event is None:
            ingestion_event = IngestionEvent(
                event_id=envelope.event_id,
                event_type=envelope.event_type,
                document_id=doc_uuid,
                version_number=envelope.version,
                job_id=job_uuid,
                topic=target_topic,
                partition=partition,
                offset=offset,
                status=EventStatus.PROCESSING.value,
                retry_count=envelope.retry_count,
                payload_json=envelope.payload,
                received_at=now,
            )
            session.add(ingestion_event)
        else:
            ingestion_event.status = EventStatus.PROCESSING.value
            ingestion_event.retry_count = envelope.retry_count
            ingestion_event.partition = partition
            ingestion_event.offset = offset
            ingestion_event.error_message = None

        await session.flush()

        # 2. Handle deletion event
        if envelope.event_type == "DOCUMENT_DELETED":
            return await self._handle_delete(
                session=session,
                envelope=envelope,
                ingestion_event=ingestion_event,
                doc_uuid=doc_uuid,
                job_uuid=job_uuid,
                started_perf=started_perf,
            )

        # 3. Load Document, Version, and Job
        if doc_uuid is None or version_uuid is None:
            raise ValueError(
                f"Event {envelope.event_id} missing required document_uuid or version_id"
            )

        doc = await session.get(Document, doc_uuid)
        version = await session.get(DocumentVersion, version_uuid)
        job = await session.get(ProcessingJob, job_uuid) if job_uuid else None

        if doc is None or version is None:
            raise ValueError(
                f"Document {doc_uuid} or Version {version_uuid} not found in database"
            )

        if job is not None:
            job.status = JobStatus.PROCESSING.value
            job.started_at = job.started_at or now
            job.attempt_count += 1
            job.error_message = None

        version.status = VersionStatus.PROCESSING.value
        await session.flush()

        await self._emit_stage_event(
            topic=self._settings.kafka_topic_document_processing,
            event_type="EXTRACTION_STARTED",
            doc_key=doc.external_id,
            version=version.version_number,
            payload={"document_uuid": str(doc.id), "version_id": str(version.id)},
        )

        # 4. Extract PDF & Chunk
        file_path = envelope.payload.get("file_path") or version.file_path
        extracted = self._extractor.extract_from_path(file_path)
        chunks = self._chunker.chunk_pages(
            pages=extracted.pages,
            document_id=str(doc.id),
            version_number=version.version_number,
            base_metadata={
                "external_id": doc.external_id,
                "title": doc.title,
                "filename": doc.filename,
            },
        )
        if not chunks:
            raise ValueError(
                f"No extractable text chunks found in PDF for {doc.external_id} v{version.version_number}"
            )

        # 5. Incremental Content-Hash Diffing against prior committed chunks
        hashes = list({c.content_hash for c in chunks})
        prior_chunks_res = await session.execute(
            select(DocumentChunk, DocumentVersion.version_number)
            .join(DocumentVersion, DocumentChunk.version_id == DocumentVersion.id)
            .where(
                DocumentChunk.document_id == doc.id,
                DocumentChunk.version_id != version.id,
                DocumentChunk.content_hash.in_(hashes),
                DocumentChunk.embedding_model == self._embeddings.model_name,
                DocumentVersion.status.in_(
                    [VersionStatus.ACTIVE.value, VersionStatus.SUPERSEDED.value]
                ),
            )
            .order_by(DocumentChunk.is_active.desc(), DocumentVersion.version_number.desc())
        )

        reusable_chunk_by_hash: dict[str, tuple[DocumentChunk, int]] = {}
        for prior_chunk, prior_ver_num in prior_chunks_res.all():
            if prior_chunk.content_hash not in reusable_chunk_by_hash:
                reusable_chunk_by_hash[prior_chunk.content_hash] = (
                    prior_chunk,
                    prior_ver_num,
                )

        point_ids_to_fetch = [
            item[0].qdrant_point_id for item in reusable_chunk_by_hash.values()
        ]
        fetched_vectors = self._vector_store.fetch_vectors_by_point_ids(
            point_ids_to_fetch
        )

        reused_map: dict[str, tuple[list[float], int]] = {}
        for ch_hash, (prior_chunk, prior_ver_num) in reusable_chunk_by_hash.items():
            vec = fetched_vectors.get(prior_chunk.qdrant_point_id)
            if vec is not None:
                reused_map[ch_hash] = (vec, prior_ver_num)

        chunks_to_embed: list[ChunkItem] = []
        chunk_vectors: dict[int, list[float]] = {}
        reused_from_version_by_idx: dict[int, int | None] = {}

        for ch in chunks:
            reused = reused_map.get(ch.content_hash)
            if reused is not None:
                vec, src_ver = reused
                chunk_vectors[ch.chunk_index] = vec
                reused_from_version_by_idx[ch.chunk_index] = src_ver
            else:
                chunks_to_embed.append(ch)
                reused_from_version_by_idx[ch.chunk_index] = None

        emb_start = time.perf_counter()
        if chunks_to_embed:
            new_vectors = self._embeddings.embed_documents(
                [c.content_text for c in chunks_to_embed]
            )
            for ch, vec in zip(chunks_to_embed, new_vectors):
                chunk_vectors[ch.chunk_index] = vec
        embedding_latency_ms = (time.perf_counter() - emb_start) * 1000.0

        # 6. Upsert vectors into Qdrant in INACTIVE/PROCESSING state first
        valid_from_utc = ensure_utc(version.valid_from) or now
        valid_until_utc = ensure_utc(version.valid_until)
        recorded_at_utc = ensure_utc(version.recorded_at) or now

        vector_records: list[VectorChunkRecord] = []
        for ch in chunks:
            payload = {
                "document_id": str(doc.id),
                "external_id": doc.external_id,
                "title": doc.title,
                "filename": doc.filename,
                "version_id": str(version.id),
                "version_number": version.version_number,
                "page_number": ch.page_number,
                "chunk_index": ch.chunk_index,
                "deterministic_chunk_id": ch.deterministic_chunk_id,
                "content_hash": ch.content_hash,
                "content_text": ch.content_text,
                "valid_from_ts": dt_to_ts(valid_from_utc),
                "valid_until_ts": dt_to_ts(valid_until_utc, default_open_ended=True),
                "recorded_at_ts": dt_to_ts(recorded_at_utc),
                "valid_from_iso": valid_from_utc.isoformat(),
                "valid_until_iso": valid_until_utc.isoformat() if valid_until_utc else None,
                "recorded_at_iso": recorded_at_utc.isoformat(),
                "version_status": VersionStatus.PROCESSING.value,
                "is_active": False,
                "is_deleted": False,
            }
            vector_records.append(
                VectorChunkRecord(
                    point_id=ch.qdrant_point_id,
                    vector=chunk_vectors[ch.chunk_index],
                    payload=payload,
                )
            )

        self._vector_store.upsert_chunks(vector_records)

        # 7. Atomic Version Activation inside PostgreSQL transaction
        doc_lock_stmt = select(Document).where(Document.id == doc.id)
        if session.bind and session.bind.dialect.name == "postgresql":
            doc_lock_stmt = doc_lock_stmt.with_for_update()
        doc = (await session.execute(doc_lock_stmt)).scalar_one()

        # Clear any partial chunks from a prior failed retry of the same version
        await session.execute(
            delete(DocumentChunk).where(DocumentChunk.version_id == version.id)
        )

        # Determine whether this version becomes ACTIVE or is a late-arriving historical version
        activation_now = datetime.now(timezone.utc)
        is_already_expired = (
            valid_until_utc is not None and valid_until_utc <= activation_now
        )
        has_newer_active = (
            doc.active_version is not None
            and doc.active_version > version.version_number
        )
        activate_as_current = not is_already_expired and not has_newer_active

        deactivated_chunks_count = 0
        superseded_versions: list[DocumentVersion] = []

        if activate_as_current:
            prior_active_res = await session.execute(
                select(DocumentVersion).where(
                    DocumentVersion.document_id == doc.id,
                    DocumentVersion.status == VersionStatus.ACTIVE.value,
                    DocumentVersion.id != version.id,
                )
            )
            superseded_versions = list(prior_active_res.scalars().all())
            for prior_ver in superseded_versions:
                prior_ver.status = VersionStatus.SUPERSEDED.value
                prior_ver.superseded_by_version_id = version.id
                prior_vf = ensure_utc(prior_ver.valid_from)
                if (
                    prior_ver.valid_until is None
                    and prior_vf is not None
                    and valid_from_utc > prior_vf
                ):
                    prior_ver.valid_until = valid_from_utc

                upd_res = await session.execute(
                    update(DocumentChunk)
                    .where(
                        DocumentChunk.version_id == prior_ver.id,
                        DocumentChunk.is_active.is_(True),
                    )
                    .values(is_active=False)
                )
                deactivated_chunks_count += int(upd_res.rowcount or 0)

            version.status = VersionStatus.ACTIVE.value
            doc.active_version = version.version_number
        else:
            version.status = VersionStatus.SUPERSEDED.value

        version.page_count = extracted.page_count
        version.error_message = None
        version.metadata_json = {
            **(version.metadata_json or {}),
            "pdf_metadata": extracted.metadata,
        }

        for ch in chunks:
            session.add(
                DocumentChunk(
                    document_id=doc.id,
                    version_id=version.id,
                    chunk_index=ch.chunk_index,
                    page_number=ch.page_number,
                    deterministic_chunk_id=ch.deterministic_chunk_id,
                    qdrant_point_id=ch.qdrant_point_id,
                    content_hash=ch.content_hash,
                    content_text=ch.content_text,
                    char_count=ch.char_count,
                    token_count=ch.token_count,
                    embedding_model=self._embeddings.model_name,
                    is_active=activate_as_current,
                    reused_from_version=reused_from_version_by_idx[ch.chunk_index],
                    metadata_json=ch.metadata,
                )
            )

        total_latency_ms = (time.perf_counter() - started_perf) * 1000.0
        reused_count = len(chunks) - len(chunks_to_embed)

        if job is not None:
            job.status = JobStatus.COMPLETED.value
            job.total_chunks = len(chunks)
            job.embedded_chunks = len(chunks_to_embed)
            job.reused_chunks = reused_count
            job.deactivated_chunks = deactivated_chunks_count
            job.latency_ms = round(total_latency_ms, 2)
            job.embedding_latency_ms = round(embedding_latency_ms, 2)
            job.completed_at = activation_now
            job.error_message = None

        ingestion_event.status = EventStatus.COMPLETED.value
        ingestion_event.processed_at = activation_now
        ingestion_event.error_message = None

        indexed_event_id = str(uuid.uuid4())
        indexed_payload = {
            "event_id": indexed_event_id,
            "event_type": "DOCUMENT_INDEXED",
            "document_id": doc.external_id,
            "version": version.version_number,
            "timestamp": activation_now.isoformat(),
            "retry_count": 0,
            "payload": {
                "document_uuid": str(doc.id),
                "version_id": str(version.id),
                "status": version.status,
                "total_chunks": len(chunks),
                "embedded_chunks": len(chunks_to_embed),
                "reused_chunks": reused_count,
            },
        }
        session.add(
            OutboxEvent(
                aggregate_type="document",
                aggregate_id=str(doc.id),
                event_id=indexed_event_id,
                event_type="DOCUMENT_INDEXED",
                topic=self._settings.kafka_topic_document_indexed,
                partition_key=doc.external_id,
                payload_json=indexed_payload,
                status=OutboxStatus.PENDING.value,
            )
        )

        # Commit durable PostgreSQL state first, then flip Qdrant visibility flags
        await session.commit()

        # Flip prior active versions to SUPERSEDED in Qdrant
        for prior_ver in superseded_versions:
            prior_vu = ensure_utc(prior_ver.valid_until)
            self._vector_store.set_payload_for_version(
                prior_ver.id,
                {
                    "is_active": False,
                    "version_status": VersionStatus.SUPERSEDED.value,
                    "valid_until_ts": dt_to_ts(prior_vu, default_open_ended=True),
                    "valid_until_iso": prior_vu.isoformat() if prior_vu else None,
                },
            )

        # Flip new version to ACTIVE (or SUPERSEDED if late-arriving historical) in Qdrant
        self._vector_store.set_payload_for_version(
            version.id,
            {
                "is_active": activate_as_current,
                "version_status": version.status,
            },
        )

        if self._cache is not None:
            await self._cache.invalidate_all_queries()

        logger.info(
            "Indexed and activated document version",
            extra={
                "extra_fields": {
                    "document_id": doc.external_id,
                    "version": version.version_number,
                    "status": version.status,
                    "total_chunks": len(chunks),
                    "embedded_chunks": len(chunks_to_embed),
                    "reused_chunks": reused_count,
                    "latency_ms": round(total_latency_ms, 2),
                }
            },
        )

        return IndexingOutcome(
            event_id=envelope.event_id,
            document_id=doc.external_id,
            version=version.version_number,
            status=version.status,
            total_chunks=len(chunks),
            embedded_chunks=len(chunks_to_embed),
            reused_chunks=reused_count,
            deactivated_chunks=deactivated_chunks_count,
            latency_ms=round(total_latency_ms, 2),
            embedding_latency_ms=round(embedding_latency_ms, 2),
        )

    async def _handle_delete(
        self,
        session: AsyncSession,
        envelope: KafkaEventEnvelope,
        ingestion_event: IngestionEvent,
        doc_uuid: uuid.UUID | None,
        job_uuid: uuid.UUID | None,
        started_perf: float,
    ) -> IndexingOutcome:
        now = datetime.now(timezone.utc)
        if doc_uuid is None:
            raise ValueError("DOCUMENT_DELETED event missing document_uuid")

        doc = await session.get(Document, doc_uuid)
        if doc is not None:
            doc.is_deleted = True
            doc.deleted_at = doc.deleted_at or now
            doc.active_version = None

            await session.execute(
                update(DocumentVersion)
                .where(DocumentVersion.document_id == doc.id)
                .values(status=VersionStatus.DELETED.value)
            )
            upd_chunks = await session.execute(
                update(DocumentChunk)
                .where(DocumentChunk.document_id == doc.id)
                .values(is_active=False)
            )
            deactivated = int(upd_chunks.rowcount or 0)
        else:
            deactivated = 0

        latency_ms = (time.perf_counter() - started_perf) * 1000.0
        if job_uuid:
            job = await session.get(ProcessingJob, job_uuid)
            if job is not None:
                job.status = JobStatus.COMPLETED.value
                job.deactivated_chunks = deactivated
                job.latency_ms = round(latency_ms, 2)
                job.completed_at = now

        ingestion_event.status = EventStatus.COMPLETED.value
        ingestion_event.processed_at = now
        await session.commit()

        if doc is not None:
            self._vector_store.set_payload_for_document(
                doc.id,
                {
                    "is_deleted": True,
                    "is_active": False,
                    "version_status": VersionStatus.DELETED.value,
                },
            )
        if self._cache is not None:
            await self._cache.invalidate_all_queries()

        return IndexingOutcome(
            event_id=envelope.event_id,
            document_id=envelope.document_id,
            version=envelope.version,
            status=VersionStatus.DELETED.value,
            deactivated_chunks=deactivated,
            latency_ms=round(latency_ms, 2),
        )
