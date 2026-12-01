from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.api.routes import documents, ingestion, query, system, temporal
from app.core.config import Settings, get_settings
from app.core.exceptions import AppError
from app.core.logging import configure_logging, get_logger
from app.database.session import close_db_engine, init_db_engine
from app.embeddings.provider import BaseEmbeddingProvider, get_embedding_provider
from app.llm.client import BaseLLMClient, GroqClient
from app.retrieval.engine import RAGRetrievalEngine
from app.services.cache import RedisCacheService
from app.services.document_service import DocumentService
from app.services.monitoring_service import MonitoringAndTemporalService
from app.vectorstore.qdrant_store import QdrantVectorStore

logger = get_logger(__name__)


def create_app(
    settings: Settings | None = None,
    embedding_provider: BaseEmbeddingProvider | None = None,
    vector_store: QdrantVectorStore | None = None,
    llm_client: BaseLLMClient | None = None,
    cache_service: RedisCacheService | None = None,
    skip_db_init: bool = False,
) -> FastAPI:
    cfg = settings or get_settings()
    configure_logging(cfg.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if not skip_db_init:
            init_db_engine(cfg)
        cfg.storage_dir.mkdir(parents=True, exist_ok=True)
        try:
            app.state.vector_store.ensure_collection()
        except Exception as exc:
            logger.warning(f"Qdrant collection initialization deferred: {exc}")
        yield
        await app.state.cache_service.close()
        if not skip_db_init:
            await close_db_engine()

    app = FastAPI(
        title=cfg.app_name,
        version="1.0.0",
        description="Event-driven Real-Time Streaming RAG platform with bitemporal knowledge management.",
        lifespan=lifespan,
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=cfg.cors_origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    emb = embedding_provider or get_embedding_provider(cfg.embedding_model_name)
    vs = vector_store or QdrantVectorStore(dimension=emb.dimension, settings=cfg)
    llm = llm_client or GroqClient(settings=cfg)
    cache = cache_service or RedisCacheService(settings=cfg)

    app.state.settings = cfg
    app.state.embedding_provider = emb
    app.state.vector_store = vs
    app.state.llm_client = llm
    app.state.cache_service = cache
    app.state.document_service = DocumentService(settings=cfg)
    app.state.monitoring_service = MonitoringAndTemporalService(
        vector_store=vs,
        cache_service=cache,
        settings=cfg,
    )
    app.state.retrieval_engine = RAGRetrievalEngine(
        embedding_provider=emb,
        vector_store=vs,
        llm_client=llm,
        cache_service=cache,
        settings=cfg,
    )

    @app.exception_handler(AppError)
    async def app_error_handler(_: Request, exc: AppError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content={
                "error": {
                    "code": exc.error_code,
                    "message": exc.message,
                    "details": exc.details,
                }
            },
        )

    app.include_router(system.router)
    app.include_router(documents.router, prefix=cfg.api_prefix)
    app.include_router(ingestion.router, prefix=cfg.api_prefix)
    app.include_router(query.router, prefix=cfg.api_prefix)
    app.include_router(temporal.router, prefix=cfg.api_prefix)

    return app


app = create_app()
