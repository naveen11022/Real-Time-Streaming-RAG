from __future__ import annotations

import re
import uuid
from datetime import datetime, timezone
from pathlib import Path

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings, get_settings
from app.core.exceptions import NotFoundError, ValidationError
from app.ingestion.pdf_extractor import compute_file_checksum, validate_pdf_bytes
from app.models.documents import (
    Document,
    DocumentChunk,
    DocumentVersion,
    VersionStatus,
)
from app.models.events import (
    JobStatus,
    JobType,
    OutboxEvent,
    OutboxStatus,
    ProcessingJob,
)
from app.schemas.documents import (
    DocumentDeleteResponse,
    DocumentListResponse,
    DocumentResponse,
    DocumentUploadResponse,
    DocumentVersionResponse,
)
from app.temporal.engine import ensure_utc


def _sanitize_external_id(raw: str) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9_-]+", "-", raw.strip()).strip("-").lower()
    return cleaned[:120] or f"doc-{uuid.uuid4().hex[:10]}"


class DocumentService:
    """Handles document lifecycle operations with transactional outbox guarantees."""

    def __init__(self, settings: Settings | None = None) -> None:
        self._settings = settings or get_settings()

    async def resolve_document(
        self, session: AsyncSession, identifier: str, include_deleted: bool = False
    ) -> Document:
        doc: Document | None = None
        try:
            uid = uuid.UUID(identifier)
            doc = await session.get(Document, uid)
        except ValueError:
            res = await session.execute(
                select(Document).where(Document.external_id == identifier)
            )
            doc = res.scalar_one_or_none()

        if doc is None or (doc.is_deleted and not include_deleted):
            raise NotFoundError(f"Document '{identifier}' was not found.")
        return doc

    async def upload_document(
        self,
        session: AsyncSession,
        filename: str,
        file_bytes: bytes,
        external_id: str | None = None,
        title: str | None = None,
        valid_from: datetime | None = None,
        valid_until: datetime | None = None,
        recorded_at: datetime | None = None,
    ) -> DocumentUploadResponse:
        if not filename.lower().endswith(".pdf"):
            raise ValidationError("Only PDF files (.pdf) are supported.")
        validate_pdf_bytes(
            file_bytes, max_size_bytes=self._settings.max_upload_size_bytes
        )

        now = datetime.now(timezone.utc)
        eff_valid_from = ensure_utc(valid_from) or now
        eff_valid_until = ensure_utc(valid_until)
        eff_recorded_at = ensure_utc(recorded_at) or now

        if eff_valid_until is not None and eff_valid_until <= eff_valid_from:
            raise ValidationError("valid_until must be strictly after valid_from.")

        checksum = compute_file_checksum(file_bytes)
        safe_filename = Path(filename).name
        doc_title = (title or Path(safe_filename).stem).strip() or safe_filename

        existing_doc: Document | None = None
        if external_id:
            res = await session.execute(
                select(Document).where(Document.external_id == external_id.strip())
            )
            existing_doc = res.scalar_one_or_none()
            if existing_doc is None:
                try:
                    existing_doc = await session.get(Document, uuid.UUID(external_id))
                except ValueError:
                    existing_doc = None

        if existing_doc is not None and not existing_doc.is_deleted:
            doc = existing_doc
            doc.latest_version += 1
            doc.filename = safe_filename
            if title:
                doc.title = doc_title
            version_number = doc.latest_version
            event_type = "DOCUMENT_UPDATED"
            job_type = JobType.UPDATE.value
        else:
            ext_id = (
                _sanitize_external_id(external_id)
                if external_id
                else f"doc_{uuid.uuid4().hex[:10]}"
            )
            # If previously deleted with same external_id, revive with incremented version
            if existing_doc is not None and existing_doc.is_deleted:
                doc = existing_doc
                doc.is_deleted = False
                doc.deleted_at = None
                doc.latest_version += 1
                doc.filename = safe_filename
                doc.title = doc_title
                version_number = doc.latest_version
                event_type = "DOCUMENT_UPDATED"
                job_type = JobType.UPDATE.value
            else:
                doc = Document(
                    external_id=ext_id,
                    title=doc_title,
                    filename=safe_filename,
                    content_type="application/pdf",
                    latest_version=1,
                    active_version=None,
                )
                session.add(doc)
                await session.flush()
                version_number = 1
                event_type = "DOCUMENT_CREATED"
                job_type = JobType.CREATE.value

        # Persist raw PDF file under shared storage path
        target_dir = self._settings.storage_dir / doc.external_id / f"v{version_number}"
        target_dir.mkdir(parents=True, exist_ok=True)
        target_path = target_dir / safe_filename
        target_path.write_bytes(file_bytes)

        version = DocumentVersion(
            document_id=doc.id,
            version_number=version_number,
            file_path=str(target_path),
            file_checksum=checksum,
            file_size_bytes=len(file_bytes),
            page_count=0,
            valid_from=eff_valid_from,
            valid_until=eff_valid_until,
            recorded_at=eff_recorded_at,
            status=VersionStatus.PENDING.value,
        )
        session.add(version)
        await session.flush()

        job = ProcessingJob(
            document_id=doc.id,
            version_id=version.id,
            job_type=job_type,
            status=JobStatus.QUEUED.value,
            max_attempts=self._settings.worker_max_retries + 1,
        )
        session.add(job)
        await session.flush()

        event_id = str(uuid.uuid4())
        envelope_dict = {
            "event_id": event_id,
            "event_type": event_type,
            "document_id": doc.external_id,
            "version": version_number,
            "timestamp": now.isoformat(),
            "retry_count": 0,
            "payload": {
                "document_uuid": str(doc.id),
                "version_id": str(version.id),
                "job_id": str(job.id),
                "file_path": str(target_path),
                "file_checksum": checksum,
                "valid_from": eff_valid_from.isoformat(),
                "valid_until": eff_valid_until.isoformat() if eff_valid_until else None,
            },
        }
        session.add(
            OutboxEvent(
                aggregate_type="document",
                aggregate_id=str(doc.id),
                event_id=event_id,
                event_type=event_type,
                topic=self._settings.kafka_topic_document_events,
                partition_key=doc.external_id,
                payload_json=envelope_dict,
                status=OutboxStatus.PENDING.value,
            )
        )
        await session.commit()

        return DocumentUploadResponse(
            document_id=doc.id,
            external_id=doc.external_id,
            title=doc.title,
            filename=doc.filename,
            version=version_number,
            job_id=job.id,
            status=job.status,
            file_checksum=checksum,
            valid_from=eff_valid_from,
            valid_until=eff_valid_until,
        )

    async def reprocess_document(
        self,
        session: AsyncSession,
        identifier: str,
        version_number: int | None = None,
    ) -> DocumentUploadResponse:
        doc = await self.resolve_document(session, identifier)
        target_ver = version_number or doc.latest_version
        ver_res = await session.execute(
            select(DocumentVersion).where(
                DocumentVersion.document_id == doc.id,
                DocumentVersion.version_number == target_ver,
            )
        )
        version = ver_res.scalar_one_or_none()
        if version is None:
            raise NotFoundError(
                f"Version v{target_ver} not found for document '{doc.external_id}'."
            )

        now = datetime.now(timezone.utc)
        job = ProcessingJob(
            document_id=doc.id,
            version_id=version.id,
            job_type=JobType.REPROCESS.value,
            status=JobStatus.QUEUED.value,
            max_attempts=self._settings.worker_max_retries + 1,
        )
        session.add(job)
        await session.flush()

        event_id = str(uuid.uuid4())
        envelope_dict = {
            "event_id": event_id,
            "event_type": "DOCUMENT_REPROCESSED",
            "document_id": doc.external_id,
            "version": version.version_number,
            "timestamp": now.isoformat(),
            "retry_count": 0,
            "payload": {
                "document_uuid": str(doc.id),
                "version_id": str(version.id),
                "job_id": str(job.id),
                "file_path": version.file_path,
                "file_checksum": version.file_checksum,
            },
        }
        session.add(
            OutboxEvent(
                aggregate_type="document",
                aggregate_id=str(doc.id),
                event_id=event_id,
                event_type="DOCUMENT_REPROCESSED",
                topic=self._settings.kafka_topic_document_events,
                partition_key=doc.external_id,
                payload_json=envelope_dict,
                status=OutboxStatus.PENDING.value,
            )
        )
        await session.commit()

        return DocumentUploadResponse(
            document_id=doc.id,
            external_id=doc.external_id,
            title=doc.title,
            filename=doc.filename,
            version=version.version_number,
            job_id=job.id,
            status=job.status,
            file_checksum=version.file_checksum,
            valid_from=version.valid_from,
            valid_until=version.valid_until,
            message="Document queued for reprocessing.",
        )

    async def delete_document(
        self, session: AsyncSession, identifier: str
    ) -> DocumentDeleteResponse:
        doc = await self.resolve_document(session, identifier)
        now = datetime.now(timezone.utc)
        doc.is_deleted = True
        doc.deleted_at = now
        doc.active_version = None

        job = ProcessingJob(
            document_id=doc.id,
            version_id=None,
            job_type=JobType.DELETE.value,
            status=JobStatus.QUEUED.value,
            max_attempts=self._settings.worker_max_retries + 1,
        )
        session.add(job)
        await session.flush()

        event_id = str(uuid.uuid4())
        envelope_dict = {
            "event_id": event_id,
            "event_type": "DOCUMENT_DELETED",
            "document_id": doc.external_id,
            "version": doc.latest_version,
            "timestamp": now.isoformat(),
            "retry_count": 0,
            "payload": {
                "document_uuid": str(doc.id),
                "job_id": str(job.id),
            },
        }
        session.add(
            OutboxEvent(
                aggregate_type="document",
                aggregate_id=str(doc.id),
                event_id=event_id,
                event_type="DOCUMENT_DELETED",
                topic=self._settings.kafka_topic_document_events,
                partition_key=doc.external_id,
                payload_json=envelope_dict,
                status=OutboxStatus.PENDING.value,
            )
        )
        await session.commit()

        return DocumentDeleteResponse(
            document_id=doc.id,
            external_id=doc.external_id,
            job_id=job.id,
            status=job.status,
            message="Document marked for deletion and queued for vector deactivation.",
        )

    async def list_documents(
        self,
        session: AsyncSession,
        page: int = 1,
        page_size: int = 20,
        include_deleted: bool = False,
    ) -> DocumentListResponse:
        base_filter = [] if include_deleted else [Document.is_deleted.is_(False)]
        total = int(
            (
                await session.execute(
                    select(func.count(Document.id)).where(*base_filter)
                )
            ).scalar_one()
        )
        rows = (
            await session.execute(
                select(Document)
                .where(*base_filter)
                .order_by(Document.updated_at.desc())
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).scalars().all()

        items = [await self._to_document_response(session, d) for d in rows]
        return DocumentListResponse(
            items=items, total=total, page=page, page_size=page_size
        )

    async def get_document(
        self, session: AsyncSession, identifier: str
    ) -> DocumentResponse:
        doc = await self.resolve_document(session, identifier)
        return await self._to_document_response(session, doc)

    async def list_versions(
        self, session: AsyncSession, identifier: str
    ) -> list[DocumentVersionResponse]:
        doc = await self.resolve_document(session, identifier, include_deleted=True)
        versions = (
            await session.execute(
                select(DocumentVersion)
                .where(DocumentVersion.document_id == doc.id)
                .order_by(DocumentVersion.version_number.desc())
            )
        ).scalars().all()

        result: list[DocumentVersionResponse] = []
        for ver in versions:
            chunk_count = int(
                (
                    await session.execute(
                        select(func.count(DocumentChunk.id)).where(
                            DocumentChunk.version_id == ver.id
                        )
                    )
                ).scalar_one()
            )
            active_chunk_count = int(
                (
                    await session.execute(
                        select(func.count(DocumentChunk.id)).where(
                            DocumentChunk.version_id == ver.id,
                            DocumentChunk.is_active.is_(True),
                        )
                    )
                ).scalar_one()
            )
            dto = DocumentVersionResponse.model_validate(ver)
            dto.filename = doc.filename
            dto.chunk_count = chunk_count
            dto.active_chunk_count = active_chunk_count
            result.append(dto)
        return result

    async def _to_document_response(
        self, session: AsyncSession, doc: Document
    ) -> DocumentResponse:
        dto = DocumentResponse.model_validate(doc)
        if doc.active_version is not None:
            ver = (
                await session.execute(
                    select(DocumentVersion).where(
                        DocumentVersion.document_id == doc.id,
                        DocumentVersion.version_number == doc.active_version,
                    )
                )
            ).scalar_one_or_none()
            if ver is not None:
                v_dto = DocumentVersionResponse.model_validate(ver)
                v_dto.filename = doc.filename
                dto.active_version_details = v_dto
        return dto
