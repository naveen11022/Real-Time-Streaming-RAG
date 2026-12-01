from __future__ import annotations

from datetime import datetime
from enum import Enum

from pydantic import BaseModel, Field


class TemporalIntent(str, Enum):
    CURRENT = "CURRENT"
    AS_OF_VALID = "AS_OF_VALID"
    AS_OF_SYSTEM = "AS_OF_SYSTEM"
    HISTORY = "HISTORY"
    OUTDATED = "OUTDATED"
    SUPERSEDED = "SUPERSEDED"


class TemporalAnalysis(BaseModel):
    intent: TemporalIntent
    target_valid_time: datetime | None = None
    target_system_time: datetime | None = None
    extracted_date_text: str | None = None
    explanation: str


class QueryRequest(BaseModel):
    query: str = Field(..., min_length=1, max_length=4000)
    document_id: str | None = None
    as_of_valid: datetime | None = None
    as_of_system: datetime | None = None
    temporal_mode: str = Field(
        default="auto",
        description="auto, current, historical, system_knowledge, history",
    )
    top_k: int | None = Field(default=None, ge=1, le=20)
    score_threshold: float | None = Field(default=None, ge=0.0, le=1.0)
    model: str | None = None


class Citation(BaseModel):
    document_id: str
    external_id: str
    title: str
    version_number: int
    page_number: int
    chunk_index: int
    deterministic_chunk_id: str
    score: float
    valid_from: datetime
    valid_until: datetime | None = None
    recorded_at: datetime
    version_status: str
    excerpt: str


class TokenUsage(BaseModel):
    prompt_tokens: int = 0
    completion_tokens: int = 0
    total_tokens: int = 0


class QueryResponse(BaseModel):
    query: str
    answer: str
    temporal_analysis: TemporalAnalysis
    citations: list[Citation]
    model: str
    usage: TokenUsage
    cached: bool = False
    latency_ms: float = 0.0
    insufficient_context: bool = False
