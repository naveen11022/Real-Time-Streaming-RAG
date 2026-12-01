from __future__ import annotations

from fastapi import APIRouter, Depends, Response, status
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import (
    get_cache_service,
    get_monitoring_service,
    get_vector_store,
)
from app.database.session import get_db_session
from app.services.cache import RedisCacheService
from app.services.monitoring_service import MonitoringAndTemporalService
from app.vectorstore.qdrant_store import QdrantVectorStore

router = APIRouter(tags=["System"])


@router.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/ready")
async def ready(
    response: Response,
    session: AsyncSession = Depends(get_db_session),
    vector_store: QdrantVectorStore = Depends(get_vector_store),
    cache_service: RedisCacheService = Depends(get_cache_service),
) -> dict[str, object]:
    db_ok = False
    try:
        await session.execute(text("SELECT 1"))
        db_ok = True
    except Exception:
        db_ok = False

    qdrant_ok = vector_store.health_check()
    redis_ok = await cache_service.health_check()
    all_ready = db_ok and qdrant_ok and redis_ok

    if not all_ready:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE

    return {
        "status": "ready" if all_ready else "not_ready",
        "checks": {
            "postgres": "ok" if db_ok else "error",
            "qdrant": "ok" if qdrant_ok else "error",
            "redis": "ok" if redis_ok else "error",
        },
    }


@router.get("/metrics")
async def metrics(
    session: AsyncSession = Depends(get_db_session),
    service: MonitoringAndTemporalService = Depends(get_monitoring_service),
) -> Response:
    m = await service.get_metrics(session)
    lines = [
        "# HELP streaming_rag_documents_total Total non-deleted documents",
        "# TYPE streaming_rag_documents_total gauge",
        f"streaming_rag_documents_total {m.total_documents}",
        "# HELP streaming_rag_versions_total Total document versions",
        "# TYPE streaming_rag_versions_total gauge",
        f"streaming_rag_versions_total {m.total_versions}",
        "# HELP streaming_rag_chunks_active Total active indexed chunks",
        "# TYPE streaming_rag_chunks_active gauge",
        f"streaming_rag_chunks_active {m.total_indexed_chunks}",
        "# HELP streaming_rag_events_processed_total Completed Kafka ingestion events",
        "# TYPE streaming_rag_events_processed_total counter",
        f"streaming_rag_events_processed_total {m.events_processed}",
        "# HELP streaming_rag_events_failed_total Failed Kafka ingestion events",
        "# TYPE streaming_rag_events_failed_total counter",
        f"streaming_rag_events_failed_total {m.failed_events}",
        "# HELP streaming_rag_events_dlq_total Dead letter queue events",
        "# TYPE streaming_rag_events_dlq_total counter",
        f"streaming_rag_events_dlq_total {m.dlq_events}",
        "# HELP streaming_rag_ingestion_latency_ms_avg Average ingestion latency in ms",
        "# TYPE streaming_rag_ingestion_latency_ms_avg gauge",
        f"streaming_rag_ingestion_latency_ms_avg {m.avg_ingestion_latency_ms}",
        "# HELP streaming_rag_embedding_latency_ms_avg Average embedding latency in ms",
        "# TYPE streaming_rag_embedding_latency_ms_avg gauge",
        f"streaming_rag_embedding_latency_ms_avg {m.avg_embedding_latency_ms}",
        "# HELP streaming_rag_query_latency_ms_avg Average query latency in ms",
        "# TYPE streaming_rag_query_latency_ms_avg gauge",
        f"streaming_rag_query_latency_ms_avg {m.avg_query_latency_ms}",
    ]
    return Response(content="\n".join(lines) + "\n", media_type="text/plain")
