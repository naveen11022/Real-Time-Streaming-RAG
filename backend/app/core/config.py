from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables and .env files."""

    model_config = SettingsConfigDict(
        env_file=(".env", "../.env"),
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    # Application
    app_name: str = "Real-Time Streaming RAG"
    app_env: Literal["development", "staging", "production", "test"] = "development"
    log_level: str = "INFO"
    api_prefix: str = "/api/v1"
    cors_origins: list[str] = Field(
        default_factory=lambda: [
            "http://localhost:5173",
            "http://localhost:3000",
            "http://127.0.0.1:5173",
        ]
    )
    api_key_header: str = "X-API-Key"
    api_auth_enabled: bool = False
    api_auth_token: str = ""

    # Storage & upload limits
    storage_dir: Path = Path("./storage")
    max_upload_size_mb: int = 50

    # PostgreSQL
    database_url: str = (
        "postgresql+asyncpg://rag_user:rag_password@localhost:5432/streaming_rag"
    )
    sync_database_url: str = (
        "postgresql+psycopg://rag_user:rag_password@localhost:5432/streaming_rag"
    )
    db_pool_size: int = 10
    db_max_overflow: int = 20
    db_pool_timeout: int = 30
    db_echo: bool = False

    # Apache Kafka
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_consumer_group: str = "rag-ingestion-workers"
    kafka_topic_document_events: str = "document-events"
    kafka_topic_document_processing: str = "document-processing"
    kafka_topic_document_indexed: str = "document-indexed"
    kafka_topic_document_failed: str = "document-failed"
    kafka_topic_document_dlq: str = "document-dlq"
    kafka_auto_offset_reset: str = "earliest"
    worker_max_retries: int = 3
    worker_retry_base_delay_seconds: float = 2.0
    outbox_poll_interval_seconds: float = 1.0
    outbox_batch_size: int = 25

    # Qdrant
    qdrant_url: str = "http://localhost:6333"
    qdrant_api_key: str | None = None
    qdrant_collection_name: str = "streaming_rag_chunks"
    qdrant_timeout_seconds: float = 15.0

    # Embeddings
    embedding_model_name: str = "sentence-transformers/all-MiniLM-L6-v2"
    embedding_dimension: int = 384
    embedding_batch_size: int = 32
    embedding_device: str = "cpu"

    # Chunking
    chunk_size: int = 800
    chunk_overlap: int = 150

    # Retrieval & RAG
    default_top_k: int = 6
    default_score_threshold: float = 0.25
    query_timeout_seconds: float = 45.0

    # Groq LLM
    groq_api_key: str = ""
    groq_base_url: str = "https://api.groq.com/openai/v1"
    groq_model: str = "llama-3.3-70b-versatile"
    groq_timeout_seconds: float = 40.0
    groq_max_retries: int = 2

    # Redis Cache
    redis_url: str = "redis://localhost:6379/0"
    cache_ttl_seconds: int = 300
    cache_enabled: bool = True

    @property
    def max_upload_size_bytes(self) -> int:
        return self.max_upload_size_mb * 1024 * 1024


@lru_cache
def get_settings() -> Settings:
    return Settings()
