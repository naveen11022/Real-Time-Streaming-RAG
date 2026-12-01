from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pymupdf
import pytest
from qdrant_client import QdrantClient
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.core.config import Settings
from app.database.base import Base
from app.database.session import get_db_session
from app.embeddings.provider import DeterministicHashEmbeddingProvider
from app.kafka.producer import BaseEventProducer
from app.llm.client import BaseLLMClient, LLMResult, LLMStreamEvent
from app.main import create_app
from app.schemas.query import TokenUsage
from app.services.cache import RedisCacheService
from app.vectorstore.qdrant_store import QdrantVectorStore


def create_pdf_bytes(pages_text: list[str], title: str = "Test Policy") -> bytes:
    """Create a real multi-page PDF document in memory using PyMuPDF."""
    doc = pymupdf.open()
    doc.set_metadata({"title": title, "author": "Test Suite"})
    for page_text in pages_text:
        page = doc.new_page()
        page.insert_text((72, 72), page_text, fontsize=11)
    pdf_bytes = doc.tobytes()
    doc.close()
    return pdf_bytes


class SpyEmbeddingProvider(DeterministicHashEmbeddingProvider):
    """Records every embed_documents call to verify incremental embedding savings."""

    def __init__(self, dimension: int = 128) -> None:
        super().__init__(dimension=dimension, model_name="spy-hash-128")
        self.embedded_batches: list[list[str]] = []

    @property
    def total_embedded_texts(self) -> int:
        return sum(len(b) for b in self.embedded_batches)

    def embed_documents(self, texts: list[str]) -> list[list[float]]:
        self.embedded_batches.append(list(texts))
        return super().embed_documents(texts)


class InMemoryKafkaBrokerSpy(BaseEventProducer):
    """Captures published Kafka topic/key/payload tuples during unit & E2E tests."""

    def __init__(self) -> None:
        self.messages: list[tuple[str, str, dict[str, Any]]] = []

    async def publish(self, topic: str, key: str, value: dict[str, Any]) -> None:
        self.messages.append((topic, key, value))

    async def close(self) -> None:
        return None

    def by_topic(self, topic: str) -> list[tuple[str, dict[str, Any]]]:
        return [(k, v) for t, k, v in self.messages if t == topic]


class ContextEchoLLMClient(BaseLLMClient):
    """Grounded mock LLM that echoes retrieved context versions & facts cleanly."""

    async def generate(
        self,
        messages: list[dict[str, str]],
        model: str | None = None,
        temperature: float = 0.1,
        max_tokens: int = 1024,
    ) -> LLMResult:
        user_msg = messages[-1]["content"]
        # Extract the first context excerpt block for deterministic grounded verification
        marker = "Context Excerpts:\n"
        idx = user_msg.find(marker)
        ctx = user_msg[idx + len(marker) :] if idx >= 0 else user_msg
        end_idx = ctx.find("\n\nUser Question:")
        if end_idx >= 0:
            ctx = ctx[:end_idx]
        return LLMResult(
            content=f"Grounded answer from retrieved context:\n{ctx}",
            model=model or "mock/grounded-model",
            usage=TokenUsage(prompt_tokens=120, completion_tokens=45, total_tokens=165),
        )

    async def stream_generate(
        self,
        messages: list[dict[str, str]],
        model: str | None = None,
        temperature: float = 0.1,
        max_tokens: int = 1024,
    ) -> AsyncIterator[LLMStreamEvent]:
        res = await self.generate(messages, model=model)
        midpoint = max(1, len(res.content) // 2)
        yield LLMStreamEvent(delta=res.content[:midpoint], model=res.model)
        yield LLMStreamEvent(delta=res.content[midpoint:], model=res.model)
        yield LLMStreamEvent(
            delta="", done=True, model=res.model, usage=res.usage
        )


@pytest.fixture
def test_settings(tmp_path: Path) -> Settings:
    db_file = tmp_path / "test.db"
    return Settings(
        app_env="test",
        storage_dir=tmp_path / "storage",
        database_url=f"sqlite+aiosqlite:///{db_file.as_posix()}",
        sync_database_url=f"sqlite:///{db_file.as_posix()}",
        cache_enabled=False,
        worker_max_retries=2,
        worker_retry_base_delay_seconds=0.01,
        chunk_size=180,
        chunk_overlap=30,
        default_score_threshold=0.0,
        embedding_dimension=128,
        groq_api_key="test-groq-key",
    )


@pytest.fixture
async def db_engine_and_factory(
    test_settings: Settings,
) -> AsyncIterator[tuple[AsyncEngine, async_sessionmaker[AsyncSession]]]:
    engine = create_async_engine(test_settings.database_url, echo=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    try:
        yield engine, factory
    finally:
        await engine.dispose()


@pytest.fixture
def qdrant_store(test_settings: Settings) -> QdrantVectorStore:
    client = QdrantClient(":memory:")
    store = QdrantVectorStore(
        client=client,
        collection_name=f"test_chunks_{uuid.uuid4().hex[:8]}",
        dimension=128,
        settings=test_settings,
    )
    store.ensure_collection()
    return store


@pytest.fixture
def spy_embeddings() -> SpyEmbeddingProvider:
    return SpyEmbeddingProvider(dimension=128)


@pytest.fixture
def broker_spy() -> InMemoryKafkaBrokerSpy:
    return InMemoryKafkaBrokerSpy()


@pytest.fixture
def mock_llm() -> ContextEchoLLMClient:
    return ContextEchoLLMClient()


@pytest.fixture
def test_app(
    test_settings: Settings,
    db_engine_and_factory: tuple[AsyncEngine, async_sessionmaker[AsyncSession]],
    qdrant_store: QdrantVectorStore,
    spy_embeddings: SpyEmbeddingProvider,
    mock_llm: ContextEchoLLMClient,
):
    _, factory = db_engine_and_factory
    cache = RedisCacheService(settings=test_settings)
    app = create_app(
        settings=test_settings,
        embedding_provider=spy_embeddings,
        vector_store=qdrant_store,
        llm_client=mock_llm,
        cache_service=cache,
        skip_db_init=True,
    )

    async def _override_db() -> AsyncIterator[AsyncSession]:
        async with factory() as session:
            yield session

    app.dependency_overrides[get_db_session] = _override_db
    return app
