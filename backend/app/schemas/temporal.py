from __future__ import annotations

import uuid
from datetime import datetime

from pydantic import BaseModel


class TemporalVersionEntry(BaseModel):
    version_id: uuid.UUID
    version_number: int
    status: str
    valid_from: datetime
    valid_until: datetime | None
    recorded_at: datetime
    superseded_by_version_id: uuid.UUID | None = None
    superseded_by_version_number: int | None = None
    is_outdated: bool
    is_currently_valid: bool
    chunk_count: int
    file_checksum: str
    summary_preview: str = ""


class VersionChangeSummary(BaseModel):
    from_version: int
    to_version: int
    changed_at: datetime
    added_chunks: int
    removed_chunks: int
    reused_chunks: int


class TemporalTimelineResponse(BaseModel):
    document_id: uuid.UUID
    external_id: str
    title: str
    active_version: int | None
    versions: list[TemporalVersionEntry]
    changes: list[VersionChangeSummary]


class TemporalCurrentResponse(BaseModel):
    document_id: uuid.UUID
    external_id: str
    title: str
    reference_time: datetime
    selected_version: TemporalVersionEntry | None = None
    message: str
