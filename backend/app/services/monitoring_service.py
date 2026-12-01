from __future__ import annotations

import uuid
from datetime import datetime, timezone

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings, get_settings
from app.core.exceptions import NotFoundError
from app.models.documents import (
    Document,
    DocumentChunk,
    DocumentVersion,
    VersionStatus,
)
from app.models.events import (
    EventStatus,
    IngestionEvent,
    ProcessingJob,
)
from app.schemas.events import (
    IngestionEventListResponse,
    IngestionEventResponse,
    IngestionMetricsResponse,
    ProcessingJobResponse,
)
from app.schemas.temporal import (
    TemporalCurrentResponse,
    TemporalTimelineResponse,
    TemporalVersionEntry,
    VersionChangeSummary,
)
from app.services.cache import RedisCacheService
from app.temporal.engine import TemporalReasoningEngine, ensure_utc
from app.vectorstore.qdrant_store import QdrantVectorStore


class MonitoringAndTemporalService:
    """Provides ingestion metrics, event monitor feeds, and temporal explorer APIs."""

    def __init__(
        self,
        vector_store: QdrantVectorStore,
        cache_service: RedisCacheService | None = None,
        temporal_engine: TemporalReasoningEngine | None = None,
        settings: Settings | None = None,
    ) -> None:
        self._settings = settings or get_settings()
        self._vector_store = vector_store
        self._cache = cache_service
        self._temporal = temporal_engine or TemporalReasoningEngine()

    async def get_job(
        self, session: AsyncSession, job_id: uuid.UUID
    ) -> ProcessingJobResponse:
        job = await session.get(ProcessingJob, job_id)
        if job is None:
            raise NotFoundError(f"Processing job '{job_id}' not found.")
        return ProcessingJobResponse.model_validate(job)

    async def list_events(
        self,
        session: AsyncSession,
        page: int = 1,
        page_size: int = 30,
        status: str | None = None,
        document_id: str | None = None,
        event_type: str | None = None,
    ) -> IngestionEventListResponse:
        filters = []
        if status:
            filters.append(IngestionEvent.status == status)
        if event_type:
            filters.append(IngestionEvent.event_type == event_type)
        if document_id:
            try:
                filters.append(IngestionEvent.document_id == uuid.UUID(document_id))
            except ValueError:
                doc = (
                    await session.execute(
                        select(Document).where(Document.external_id == document_id)
                    )
                ).scalar_one_or_none()
                if doc is not None:
                    filters.append(IngestionEvent.document_id == doc.id)
                else:
                    return IngestionEventListResponse(
                        items=[], total=0, page=page, page_size=page_size
                    )

        total = int(
            (
                await session.execute(
                    select(func.count(IngestionEvent.id)).where(*filters)
                )
            ).scalar_one()
        )
        rows = (
            await session.execute(
                select(IngestionEvent)
                .where(*filters)
                .order_by(IngestionEvent.received_at.desc())
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).scalars().all()

        return IngestionEventListResponse(
            items=[IngestionEventResponse.model_validate(r) for r in rows],
            total=total,
            page=page,
            page_size=page_size,
        )

    async def get_metrics(self, session: AsyncSession) -> IngestionMetricsResponse:
        total_docs = int(
            (
                await session.execute(
                    select(func.count(Document.id)).where(Document.is_deleted.is_(False))
                )
            ).scalar_one()
        )
        total_versions = int(
            (await session.execute(select(func.count(DocumentVersion.id)))).scalar_one()
        )
        active_versions = int(
            (
                await session.execute(
                    select(func.count(DocumentVersion.id)).where(
                        DocumentVersion.status == VersionStatus.ACTIVE.value
                    )
                )
            ).scalar_one()
        )
        total_chunks = int(
            (
                await session.execute(
                    select(func.count(DocumentChunk.id)).where(
                        DocumentChunk.is_active.is_(True)
                    )
                )
            ).scalar_one()
        )
        events_processed = int(
            (
                await session.execute(
                    select(func.count(IngestionEvent.id)).where(
                        IngestionEvent.status == EventStatus.COMPLETED.value
                    )
                )
            ).scalar_one()
        )
        failed_events = int(
            (
                await session.execute(
                    select(func.count(IngestionEvent.id)).where(
                        IngestionEvent.status == EventStatus.FAILED.value
                    )
                )
            ).scalar_one()
        )
        dlq_events = int(
            (
                await session.execute(
                    select(func.count(IngestionEvent.id)).where(
                        IngestionEvent.status == EventStatus.DLQ.value
                    )
                )
            ).scalar_one()
        )
        avg_ing_latency = float(
            (
                await session.execute(
                    select(func.avg(ProcessingJob.latency_ms)).where(
                        ProcessingJob.latency_ms.is_not(None)
                    )
                )
            ).scalar_one()
            or 0.0
        )
        avg_emb_latency = float(
            (
                await session.execute(
                    select(func.avg(ProcessingJob.embedding_latency_ms)).where(
                        ProcessingJob.embedding_latency_ms.is_not(None)
                    )
                )
            ).scalar_one()
            or 0.0
        )
        avg_query_latency = (
            await self._cache.get_average_query_latency() if self._cache else 0.0
        )
        qdrant_ok = self._vector_store.health_check()
        qdrant_points = (
            self._vector_store.count_points(only_active=True) if qdrant_ok else None
        )
        kb_status = (
            "READY"
            if qdrant_ok and active_versions > 0
            else ("IDLE" if qdrant_ok else "DEGRADED")
        )

        return IngestionMetricsResponse(
            total_documents=total_docs,
            total_versions=total_versions,
            active_versions=active_versions,
            total_indexed_chunks=total_chunks,
            events_processed=events_processed,
            failed_events=failed_events,
            dlq_events=dlq_events,
            avg_ingestion_latency_ms=round(avg_ing_latency, 2),
            avg_embedding_latency_ms=round(avg_emb_latency, 2),
            avg_query_latency_ms=round(avg_query_latency, 2),
            knowledge_base_status=kb_status,
            qdrant_points_count=qdrant_points,
            cache_enabled=self._settings.cache_enabled,
        )

    async def _resolve_doc(self, session: AsyncSession, identifier: str) -> Document:
        doc: Document | None = None
        try:
            doc = await session.get(Document, uuid.UUID(identifier))
        except ValueError:
            doc = (
                await session.execute(
                    select(Document).where(Document.external_id == identifier)
                )
            ).scalar_one_or_none()
        if doc is None:
            raise NotFoundError(f"Document '{identifier}' not found.")
        return doc

    async def _build_version_entry(
        self,
        session: AsyncSession,
        ver: DocumentVersion,
        version_num_by_id: dict[uuid.UUID, int],
        now: datetime,
    ) -> TemporalVersionEntry:
        chunks = (
            await session.execute(
                select(DocumentChunk)
                .where(DocumentChunk.version_id == ver.id)
                .order_by(DocumentChunk.chunk_index.asc())
            )
        ).scalars().all()
        vf = ensure_utc(ver.valid_from) or now
        vu = ensure_utc(ver.valid_until)
        is_currently_valid = (
            ver.status == VersionStatus.ACTIVE.value
            and vf <= now
            and (vu is None or vu > now)
        )
        is_outdated = (
            ver.status == VersionStatus.SUPERSEDED.value
            or (vu is not None and vu <= now)
        )
        preview = chunks[0].content_text[:240] if chunks else ""
        return TemporalVersionEntry(
            version_id=ver.id,
            version_number=ver.version_number,
            status=ver.status,
            valid_from=ver.valid_from,
            valid_until=ver.valid_until,
            recorded_at=ver.recorded_at,
            superseded_by_version_id=ver.superseded_by_version_id,
            superseded_by_version_number=(
                version_num_by_id.get(ver.superseded_by_version_id)
                if ver.superseded_by_version_id
                else None
            ),
            is_outdated=is_outdated,
            is_currently_valid=is_currently_valid,
            chunk_count=len(chunks),
            file_checksum=ver.file_checksum,
            summary_preview=preview,
        )

    async def get_temporal_history(
        self, session: AsyncSession, identifier: str
    ) -> TemporalTimelineResponse:
        doc = await self._resolve_doc(session, identifier)
        versions = list(
            (
                await session.execute(
                    select(DocumentVersion)
                    .where(DocumentVersion.document_id == doc.id)
                    .order_by(DocumentVersion.version_number.asc())
                )
            )
            .scalars()
            .all()
        )
        now = datetime.now(timezone.utc)
        version_num_by_id = {v.id: v.version_number for v in versions}
        entries = [
            await self._build_version_entry(session, v, version_num_by_id, now)
            for v in versions
        ]

        # Build pairwise version change summary based on content_hash
        changes: list[VersionChangeSummary] = []
        hashes_by_version: dict[uuid.UUID, set[str]] = {}
        reused_by_version: dict[uuid.UUID, int] = {}
        for v in versions:
            rows = (
                await session.execute(
                    select(
                        DocumentChunk.content_hash, DocumentChunk.reused_from_version
                    ).where(DocumentChunk.version_id == v.id)
                )
            ).all()
            hashes_by_version[v.id] = {r[0] for r in rows}
            reused_by_version[v.id] = sum(1 for r in rows if r[1] is not None)

        for prev_v, curr_v in zip(versions, versions[1:]):
            prev_hashes = hashes_by_version.get(prev_v.id, set())
            curr_hashes = hashes_by_version.get(curr_v.id, set())
            changes.append(
                VersionChangeSummary(
                    from_version=prev_v.version_number,
                    to_version=curr_v.version_number,
                    changed_at=curr_v.recorded_at,
                    added_chunks=len(curr_hashes - prev_hashes),
                    removed_chunks=len(prev_hashes - curr_hashes),
                    reused_chunks=reused_by_version.get(curr_v.id, 0),
                )
            )

        return TemporalTimelineResponse(
            document_id=doc.id,
            external_id=doc.external_id,
            title=doc.title,
            active_version=doc.active_version,
            versions=list(reversed(entries)),
            changes=changes,
        )

    async def get_temporal_current(
        self,
        session: AsyncSession,
        identifier: str,
        at_time: datetime | None = None,
    ) -> TemporalCurrentResponse:
        doc = await self._resolve_doc(session, identifier)
        ref_time = ensure_utc(at_time) or datetime.now(timezone.utc)
        versions = list(
            (
                await session.execute(
                    select(DocumentVersion).where(
                        DocumentVersion.document_id == doc.id
                    )
                )
            )
            .scalars()
            .all()
        )
        version_num_by_id = {v.id: v.version_number for v in versions}
        best = self._temporal.select_best_version_at_valid_time(versions, ref_time)
        entry = (
            await self._build_version_entry(session, best, version_num_by_id, ref_time)
            if best is not None
            else None
        )
        msg = (
            f"Version v{best.version_number} is valid at {ref_time.isoformat()}."
            if best is not None
            else f"No valid committed version exists at {ref_time.isoformat()}."
        )
        return TemporalCurrentResponse(
            document_id=doc.id,
            external_id=doc.external_id,
            title=doc.title,
            reference_time=ref_time,
            selected_version=entry,
            message=msg,
        )
