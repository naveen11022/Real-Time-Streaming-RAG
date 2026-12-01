from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class KafkaEventEnvelope(BaseModel):
    """Canonical Kafka event schema across all topics."""

    event_id: str
    event_type: str
    document_id: str
    version: int
    timestamp: datetime
    retry_count: int = 0
    payload: dict[str, Any] = Field(default_factory=dict)


class ProcessingJobResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    document_id: uuid.UUID
    version_id: uuid.UUID | None
    job_type: str
    status: str
    attempt_count: int
    max_attempts: int
    total_chunks: int
    embedded_chunks: int
    reused_chunks: int
    deactivated_chunks: int
    latency_ms: float | None = None
    embedding_latency_ms: float | None = None
    error_message: str | None = None
    started_at: datetime | None = None
    completed_at: datetime | None = None
    created_at: datetime
    updated_at: datetime


class IngestionEventResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    event_id: str
    event_type: str
    document_id: uuid.UUID | None
    version_number: int | None
    job_id: uuid.UUID | None
    topic: str
    partition: int | None = None
    offset: int | None = None
    status: str
    retry_count: int
    payload_json: dict[str, Any] = Field(default_factory=dict)
    error_message: str | None = None
    received_at: datetime
    processed_at: datetime | None = None


class IngestionEventListResponse(BaseModel):
    items: list[IngestionEventResponse]
    total: int
    page: int
    page_size: int


class IngestionMetricsResponse(BaseModel):
    total_documents: int
    total_versions: int
    active_versions: int
    total_indexed_chunks: int
    events_processed: int
    failed_events: int
    dlq_events: int
    avg_ingestion_latency_ms: float
    avg_embedding_latency_ms: float
    avg_query_latency_ms: float
    knowledge_base_status: str
    qdrant_points_count: int | None = None
    cache_enabled: bool = True
