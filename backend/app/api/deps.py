from __future__ import annotations

from fastapi import Depends, Request, Security
from fastapi.security import APIKeyHeader

from app.core.config import Settings, get_settings
from app.core.exceptions import UnauthorizedError
from app.retrieval.engine import RAGRetrievalEngine
from app.services.cache import RedisCacheService
from app.services.document_service import DocumentService
from app.services.monitoring_service import MonitoringAndTemporalService
from app.vectorstore.qdrant_store import QdrantVectorStore

_api_key_scheme = APIKeyHeader(name="X-API-Key", auto_error=False)


async def verify_api_key(
    request: Request,
    api_key: str | None = Security(_api_key_scheme),
) -> None:
    """Authentication-ready guard enforced when API_AUTH_ENABLED=true."""
    settings: Settings = request.app.state.settings
    if not settings.api_auth_enabled:
        return
    if not settings.api_auth_token or api_key != settings.api_auth_token:
        raise UnauthorizedError("Invalid or missing API key.")


def get_document_service(request: Request) -> DocumentService:
    return request.app.state.document_service


def get_monitoring_service(request: Request) -> MonitoringAndTemporalService:
    return request.app.state.monitoring_service


def get_retrieval_engine(request: Request) -> RAGRetrievalEngine:
    return request.app.state.retrieval_engine


def get_vector_store(request: Request) -> QdrantVectorStore:
    return request.app.state.vector_store


def get_cache_service(request: Request) -> RedisCacheService:
    return request.app.state.cache_service
