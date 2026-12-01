from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone

import httpx
import pytest
from sqlalchemy import func, select

from app.core.config import Settings
from app.models.documents import (
    Document,
    DocumentChunk,
    DocumentVersion,
    VersionStatus,
)
from app.models.events import EventStatus, IngestionEvent, JobStatus, OutboxEvent, ProcessingJob
from app.schemas.events import KafkaEventEnvelope
from app.services.cache import RedisCacheService
from app.services.indexing import IncrementalIndexingService
from app.vectorstore.qdrant_store import QdrantVectorStore
from app.workers.ingestion_worker import IngestionWorkerRunner
from app.workers.outbox_relay import OutboxRelayService
from tests.conftest import InMemoryKafkaBrokerSpy, SpyEmbeddingProvider, create_pdf_bytes


async def _flush_outbox_to_worker(
    factory,
    relay: OutboxRelayService,
    worker: IngestionWorkerRunner,
    broker: InMemoryKafkaBrokerSpy,
    topic: str,
) -> list[str]:
    async with factory() as session:
        await relay.dispatch_pending_batch(session)
    published = broker.by_topic(topic)
    broker.messages.clear()
    statuses = []
    for _, raw in published:
        env = KafkaEventEnvelope.model_validate(raw)
        st = await worker.process_envelope_with_retry(env, topic=topic)
        statuses.append(st)
    return statuses


async def test_e2e_tests_1_to_7(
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
        # ------------------------------------------------------------------
        # TEST 1: Upload document v1, process asynchronously, query & verify
        # ------------------------------------------------------------------
        chunk_1 = "Section 1: All domestic travel must be booked at least 7 days in advance via the corporate portal."
        chunk_2_v1 = "Section 2: Daily meal reimbursement limit is 50 USD per traveler effective January 2026."
        chunk_3 = "Section 3: Receipts are mandatory for any expense exceeding 15 USD."
        pdf_v1 = create_pdf_bytes([f"{chunk_1}\n\n{chunk_2_v1}\n\n{chunk_3}"], title="Travel Policy")

        resp_v1 = await client.post(
            "/api/v1/documents/upload",
            files={"file": ("travel_policy_v1.pdf", pdf_v1, "application/pdf")},
            data={
                "document_id": "travel-policy",
                "title": "Corporate Travel Policy",
                "valid_from": "2026-01-01T00:00:00Z",
            },
        )
        assert resp_v1.status_code == 202
        up_v1 = resp_v1.json()
        assert up_v1["version"] == 1
        assert up_v1["external_id"] == "travel-policy"

        statuses = await _flush_outbox_to_worker(
            factory, relay, worker, broker_spy, test_settings.kafka_topic_document_events
        )
        assert statuses == [VersionStatus.ACTIVE.value]
        embedded_after_v1 = spy_embeddings.total_embedded_texts
        assert embedded_after_v1 >= 1

        q1 = await client.post(
            "/api/v1/query",
            json={"query": "What is the meal reimbursement limit?"},
        )
        assert q1.status_code == 200
        q1_data = q1.json()
        assert "50 USD" in q1_data["answer"]
        assert q1_data["citations"][0]["version_number"] == 1

        # ------------------------------------------------------------------
        # TEST 2: Upload v2 with unchanged + changed + added chunks -> incremental embedding
        # ------------------------------------------------------------------
        chunk_2_v2 = "Section 2: Daily meal reimbursement limit is 85 USD per traveler effective March 2026."
        chunk_4_added = "Section 4: Electric vehicle rental upgrades are pre-approved for business trips."
        pdf_v2 = create_pdf_bytes(
            [f"{chunk_1}\n\n{chunk_2_v2}\n\n{chunk_3}\n\n{chunk_4_added}"],
            title="Travel Policy",
        )

        resp_v2 = await client.post(
            "/api/v1/documents/upload",
            files={"file": ("travel_policy_v2.pdf", pdf_v2, "application/pdf")},
            data={
                "document_id": "travel-policy",
                "title": "Corporate Travel Policy",
                "valid_from": "2026-03-01T00:00:00Z",
            },
        )
        assert resp_v2.status_code == 202
        up_v2 = resp_v2.json()
        assert up_v2["version"] == 2

        # Capture the v2 event before flushing for TEST 7 concurrency simulation
        async with factory() as session:
            await relay.dispatch_pending_batch(session)
        v2_events = broker_spy.by_topic(test_settings.kafka_topic_document_events)
        assert len(v2_events) == 1
        v2_envelope = KafkaEventEnvelope.model_validate(v2_events[0][1])
        broker_spy.messages.clear()

        # ------------------------------------------------------------------
        # TEST 7: Query while v2 is queued/processing -> API remains available & only serves v1
        # ------------------------------------------------------------------
        q_during_update = await client.post(
            "/api/v1/query",
            json={"query": "What is the current meal reimbursement limit?"},
        )
        assert q_during_update.status_code == 200
        q_dur = q_during_update.json()
        assert all(c["version_number"] == 1 for c in q_dur["citations"])
        assert "50 USD" in q_dur["answer"]
        assert "85 USD" not in q_dur["answer"]

        # Now process v2 in worker
        v2_status = await worker.process_envelope_with_retry(
            v2_envelope, topic=test_settings.kafka_topic_document_events
        )
        assert v2_status == VersionStatus.ACTIVE.value

        job_v2_resp = await client.get(f"/api/v1/ingestion/jobs/{up_v2['job_id']}")
        assert job_v2_resp.status_code == 200
        job_v2 = job_v2_resp.json()
        assert job_v2["status"] == JobStatus.COMPLETED.value
        assert job_v2["reused_chunks"] >= 1
        assert job_v2["embedded_chunks"] < job_v2["total_chunks"]

        # Verify v1 remains SUPERSEDED with closed valid_until = 2026-03-01
        vers_resp = await client.get("/api/v1/documents/travel-policy/versions")
        assert vers_resp.status_code == 200
        vers_list = vers_resp.json()
        assert len(vers_list) == 2
        assert vers_list[0]["version_number"] == 2
        assert vers_list[0]["status"] == "ACTIVE"
        assert vers_list[1]["version_number"] == 1
        assert vers_list[1]["status"] == "SUPERSEDED"

        # ------------------------------------------------------------------
        # TEST 3: Current-time question returns v2 (85 USD), not v1
        # ------------------------------------------------------------------
        q_curr = await client.post(
            "/api/v1/query",
            json={"query": "What is the current meal reimbursement limit?"},
        )
        assert q_curr.status_code == 200
        q_curr_data = q_curr.json()
        assert q_curr_data["temporal_analysis"]["intent"] == "CURRENT"
        assert all(c["version_number"] == 2 for c in q_curr_data["citations"])
        assert "85 USD" in q_curr_data["answer"]

        # ------------------------------------------------------------------
        # TEST 4: Historical question returns v1 (50 USD), not v2
        # ------------------------------------------------------------------
        q_hist = await client.post(
            "/api/v1/query",
            json={"query": "What was the meal reimbursement limit on 2026-01-15?"},
        )
        assert q_hist.status_code == 200
        q_hist_data = q_hist.json()
        assert q_hist_data["temporal_analysis"]["intent"] == "AS_OF_VALID"
        assert len(q_hist_data["citations"]) >= 1
        assert all(c["version_number"] == 1 for c in q_hist_data["citations"])
        assert "50 USD" in q_hist_data["answer"]

        # Verify Temporal Explorer APIs
        hist_api = await client.get("/api/v1/temporal/history/travel-policy")
        assert hist_api.status_code == 200
        assert len(hist_api.json()["changes"]) == 1

        curr_api = await client.get(
            "/api/v1/temporal/current/travel-policy?at=2026-01-15T12:00:00Z"
        )
        assert curr_api.status_code == 200
        assert curr_api.json()["selected_version"]["version_number"] == 1

        # Verify Streaming SSE endpoint works cleanly
        stream_resp = await client.post(
            "/api/v1/query/stream",
            json={"query": "What is the current electric vehicle policy?"},
        )
        assert stream_resp.status_code == 200
        assert "event" in stream_resp.text or "data:" in stream_resp.text
        assert "Electric vehicle" in stream_resp.text

        # ------------------------------------------------------------------
        # TEST 5: Duplicate Kafka event does not create duplicate chunks or vectors
        # ------------------------------------------------------------------
        async with factory() as session:
            before_chunks = int(
                (await session.execute(select(func.count(DocumentChunk.id)))).scalar_one()
            )
        dup_status = await worker.process_envelope_with_retry(
            v2_envelope, topic=test_settings.kafka_topic_document_events
        )
        assert dup_status == EventStatus.DUPLICATE_SKIPPED.value
        async with factory() as session:
            after_chunks = int(
                (await session.execute(select(func.count(DocumentChunk.id)))).scalar_one()
            )
        assert after_chunks == before_chunks

        # ------------------------------------------------------------------
        # TEST 6: Simulate worker failure -> verify retry and DLQ behavior
        # ------------------------------------------------------------------
        bad_pdf = create_pdf_bytes(["Temporary content"])
        resp_bad = await client.post(
            "/api/v1/documents/upload",
            files={"file": ("broken_doc.pdf", bad_pdf, "application/pdf")},
            data={"document_id": "broken-doc", "title": "Broken Doc"},
        )
        assert resp_bad.status_code == 202
        bad_up = resp_bad.json()

        async with factory() as session:
            await relay.dispatch_pending_batch(session)
        bad_events = broker_spy.by_topic(test_settings.kafka_topic_document_events)
        assert len(bad_events) == 1
        bad_env = KafkaEventEnvelope.model_validate(bad_events[0][1])
        # Inject missing file path so extraction fails on every retry
        bad_env.payload["file_path"] = str(test_settings.storage_dir / "nonexistent.pdf")
        broker_spy.messages.clear()

        dlq_status = await worker.process_envelope_with_retry(
            bad_env, topic=test_settings.kafka_topic_document_events
        )
        assert dlq_status == EventStatus.DLQ.value

        failed_msgs = broker_spy.by_topic(test_settings.kafka_topic_document_failed)
        dlq_msgs = broker_spy.by_topic(test_settings.kafka_topic_document_dlq)
        assert len(failed_msgs) == test_settings.worker_max_retries + 1
        assert len(dlq_msgs) == 1
        assert dlq_msgs[0][1]["event_type"] == "DOCUMENT_DLQ"

        bad_job_resp = await client.get(f"/api/v1/ingestion/jobs/{bad_up['job_id']}")
        assert bad_job_resp.status_code == 200
        assert bad_job_resp.json()["status"] == JobStatus.DLQ.value

        # Verify metrics and events monitor endpoints
        metrics_resp = await client.get("/api/v1/ingestion/metrics")
        assert metrics_resp.status_code == 200
        m = metrics_resp.json()
        assert m["dlq_events"] >= 1
        assert m["events_processed"] >= 2
        assert m["total_documents"] >= 1

        events_resp = await client.get("/api/v1/ingestion/events")
        assert events_resp.status_code == 200
        assert events_resp.json()["total"] >= 3

        prom_resp = await client.get("/metrics")
        assert prom_resp.status_code == 200
        assert "streaming_rag_documents_total" in prom_resp.text

        # Delete document & verify vectors deactivated
        del_resp = await client.delete("/api/v1/documents/travel-policy")
        assert del_resp.status_code == 200
        await _flush_outbox_to_worker(
            factory, relay, worker, broker_spy, test_settings.kafka_topic_document_events
        )
        q_after_del = await client.post(
            "/api/v1/query",
            json={"query": "What is the current meal reimbursement limit?"},
        )
        assert q_after_del.status_code == 200
        assert q_after_del.json()["insufficient_context"] is True
