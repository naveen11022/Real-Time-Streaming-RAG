from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class DocumentUploadResponse(BaseModel):
    document_id: uuid.UUID
    external_id: str
    title: str
    filename: str
    version: int
    job_id: uuid.UUID
    status: str
    file_checksum: str
    valid_from: datetime
    valid_until: datetime | None = None
    message: str = "Document accepted for asynchronous ingestion."


class DocumentVersionResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    document_id: uuid.UUID
    version_number: int
    filename: str | None = None
    file_path: str
    file_checksum: str
    file_size_bytes: int
    page_count: int
    valid_from: datetime
    valid_until: datetime | None
    recorded_at: datetime
    status: str
    superseded_by_version_id: uuid.UUID | None = None
    error_message: str | None = None
    chunk_count: int = 0
    active_chunk_count: int = 0
    metadata_json: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime
    updated_at: datetime


class DocumentResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    external_id: str
    title: str
    filename: str
    content_type: str
    latest_version: int
    active_version: int | None
    is_deleted: bool
    deleted_at: datetime | None = None
    created_at: datetime
    updated_at: datetime
    active_version_details: DocumentVersionResponse | None = None


class DocumentListResponse(BaseModel):
    items: list[DocumentResponse]
    total: int
    page: int
    page_size: int


class DocumentDeleteResponse(BaseModel):
    document_id: uuid.UUID
    external_id: str
    job_id: uuid.UUID
    status: str
    message: str
