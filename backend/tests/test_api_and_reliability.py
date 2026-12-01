from __future__ import annotations

import httpx

from app.core.config import Settings
from app.database.session import get_db_session
from app.main import create_app
from app.models.documents import VersionStatus
from app.services.cache import RedisCacheService
from app.services.indexing import IncrementalIndexingService
from app.vectorstore.qdrant_store import QdrantVectorStore
from app.workers.ingestion_worker import IngestionWorkerRunner
from app.workers.outbox_relay import OutboxRelayService
from tests.conftest import (
    ContextEchoLLMClient,
    InMemoryKafkaBrokerSpy,
    SpyEmbeddingProvider,
    create_pdf_bytes,
)


async def test_health_and_api_key_auth_guard(
    test_settings: Settings,
    db_engine_and_factory,
    qdrant_store: QdrantVectorStore,
    spy_embeddings: SpyEmbeddingProvider,
    mock_llm: ContextEchoLLMClient,
):
    _, factory = db_engine_and_factory
    auth_settings = test_settings.model_copy(
        update={"api_auth_enabled": True, "api_auth_token": "super-secret-token"}
    )
    app = create_app(
        settings=auth_settings,
        embedding_provider=spy_embeddings,
        vector_store=qdrant_store,
        llm_client=mock_llm,
        cache_service=RedisCacheService(settings=auth_settings),
        skip_db_init=True,
    )

    async def _override_db():
        async with factory() as s:
            yield s

    app.dependency_overrides[get_db_session] = _override_db

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        h = await client.get("/health")
        assert h.status_code == 200
        assert h.json()["status"] == "ok"

        unauth = await client.get("/api/v1/documents")
        assert unauth.status_code == 401

        auth_ok = await client.get(
            "/api/v1/documents", headers={"X-API-Key": "super-secret-token"}
        )
        assert auth_ok.status_code == 200


async def test_late_arriving_expired_version_does_not_override_active(
    test_app,
    test_settings: Settings,
    db_engine_and_factory,
    qdrant_store: QdrantVectorStore,
    spy_embeddings: SpyEmbeddingProvider,
    broker_spy: InMemoryKafkaBrokerSpy,
):
    _, factory = db_engine_and_factory
    cache = RedisCacheService(settings=test_settings)
    indexing = IncrementalIndexingService(
        embedding_provider=spy_embeddings,
        vector_store=qdrant_store,
        cache_service=cache,
        producer=broker_spy,
        settings=test_settings,
    )
    relay = OutboxRelayService(producer=broker_spy, settings=test_settings)
    worker = IngestionWorkerRunner(
        session_factory=factory,
        indexing_service=indexing,
        producer=broker_spy,
        settings=test_settings,
    )

    transport = httpx.ASGITransport(app=test_app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # v1 is current open-ended policy from 2026-06-01 onward
        p1 = create_pdf_bytes(["Current 2026-06 policy: remote work 3 days per week."])
        r1 = await client.post(
            "/api/v1/documents/upload",
            files={"file": ("remote_current.pdf", p1, "application/pdf")},
            data={
                "document_id": "remote-policy",
                "valid_from": "2026-06-01T00:00:00Z",
            },
        )
        assert r1.status_code == 202

        async with factory() as s:
            await relay.dispatch_pending_batch(s)
        for _, raw in broker_spy.by_topic(test_settings.kafka_topic_document_events):
            from app.schemas.events import KafkaEventEnvelope

            await worker.process_envelope_with_retry(KafkaEventEnvelope.model_validate(raw))
        broker_spy.messages.clear()

        # Late-arriving historical backfill for 2025 (already expired)
        p_backfill = create_pdf_bytes(["Historical 2025 policy: remote work 1 day per week."])
        r2 = await client.post(
            "/api/v1/documents/upload",
            files={"file": ("remote_2025.pdf", p_backfill, "application/pdf")},
            data={
                "document_id": "remote-policy",
                "valid_from": "2025-01-01T00:00:00Z",
                "valid_until": "2025-12-31T23:59:59Z",
            },
        )
        assert r2.status_code == 202

        async with factory() as s:
            await relay.dispatch_pending_batch(s)
        for _, raw in broker_spy.by_topic(test_settings.kafka_topic_document_events):
            from app.schemas.events import KafkaEventEnvelope

            st = await worker.process_envelope_with_retry(
                KafkaEventEnvelope.model_validate(raw)
            )
            assert st == VersionStatus.SUPERSEDED.value

        # Active version must STILL be v1 (3 days per week)!
        doc_resp = await client.get("/api/v1/documents/remote-policy")
        assert doc_resp.status_code == 200
        assert doc_resp.json()["active_version"] == 1

        q_now = await client.post(
            "/api/v1/query", json={"query": "What is the current remote work policy?"}
        )
        assert "3 days" in q_now.json()["answer"]

        q_2025 = await client.post(
            "/api/v1/query", json={"query": "What was the remote work policy on 2025-06-15?"}
        )
        assert "1 day" in q_2025.json()["answer"]
