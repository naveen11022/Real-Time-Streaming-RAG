from __future__ import annotations

import uuid
from datetime import datetime, timezone

import httpx
import pytest
from sqlalchemy import select

from app.core.config import Settings
from app.core.exceptions import ExternalServiceError
from app.llm.client import GroqClient
from app.models.events import OutboxEvent, OutboxStatus
from app.schemas.events import KafkaEventEnvelope
from app.workers.outbox_relay import OutboxRelayService
from tests.conftest import InMemoryKafkaBrokerSpy


def test_kafka_event_envelope_validation():
    env = KafkaEventEnvelope(
        event_id=str(uuid.uuid4()),
        event_type="DOCUMENT_UPDATED",
        document_id="doc_101",
        version=2,
        timestamp=datetime.now(timezone.utc),
        payload={"file_path": "storage/doc_101.pdf"},
    )
    dumped = env.model_dump(mode="json")
    restored = KafkaEventEnvelope.model_validate(dumped)
    assert restored.document_id == "doc_101"
    assert restored.version == 2


async def test_outbox_relay_publishes_and_marks_published(
    db_engine_and_factory, broker_spy: InMemoryKafkaBrokerSpy, test_settings: Settings
):
    _, factory = db_engine_and_factory
    evt_id = str(uuid.uuid4())
    async with factory() as session:
        session.add(
            OutboxEvent(
                aggregate_type="document",
                aggregate_id="doc_1",
                event_id=evt_id,
                event_type="DOCUMENT_CREATED",
                topic=test_settings.kafka_topic_document_events,
                partition_key="doc_1",
                payload_json={"event_id": evt_id, "document_id": "doc_1"},
                status=OutboxStatus.PENDING.value,
            )
        )
        await session.commit()

    relay = OutboxRelayService(producer=broker_spy, settings=test_settings)
    async with factory() as session:
        count = await relay.dispatch_pending_batch(session)
        assert count == 1

    assert len(broker_spy.by_topic(test_settings.kafka_topic_document_events)) == 1

    async with factory() as session:
        row = (
            await session.execute(
                select(OutboxEvent).where(OutboxEvent.event_id == evt_id)
            )
        ).scalar_one()
        assert row.status == OutboxStatus.PUBLISHED.value
        assert row.published_at is not None


async def test_groq_client_generate_with_retry(monkeypatch, test_settings: Settings):
    attempts = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        attempts["count"] += 1
        assert request.headers["Authorization"] == "Bearer test-groq-key"
        assert str(request.url).startswith("https://api.groq.com/openai/v1")
        if attempts["count"] == 1:
            return httpx.Response(429, json={"error": "rate_limit"})
        return httpx.Response(
            200,
            json={
                "model": "llama-3.3-70b-versatile",
                "choices": [{"message": {"content": "Reimbursement cap is $75."}}],
                "usage": {
                    "prompt_tokens": 50,
                    "completion_tokens": 12,
                    "total_tokens": 62,
                },
            },
        )

    transport = httpx.MockTransport(handler)
    orig_async_client = httpx.AsyncClient

    def patched_async_client(*args, **kwargs):
        kwargs["transport"] = transport
        return orig_async_client(*args, **kwargs)

    monkeypatch.setattr(httpx, "AsyncClient", patched_async_client)

    client = GroqClient(settings=test_settings)
    res = await client.generate([{"role": "user", "content": "Hello"}])
    assert attempts["count"] == 2
    assert res.content == "Reimbursement cap is $75."
    assert res.usage.total_tokens == 62


async def test_groq_client_stream_and_missing_key(
    monkeypatch, test_settings: Settings
):
    sse_body = (
        'data: {"model":"llama-3.3-70b-versatile","choices":[{"delta":{"content":"Policy "}}]}\n\n'
        'data: {"model":"llama-3.3-70b-versatile","choices":[{"delta":{"content":"cap $75"}}],"x_groq":{"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}}\n\n'
        "data: [DONE]\n\n"
    )

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            content=sse_body.encode("utf-8"),
            headers={"content-type": "text/event-stream"},
        )

    transport = httpx.MockTransport(handler)
    orig_async_client = httpx.AsyncClient

    def patched_async_client(*args, **kwargs):
        kwargs["transport"] = transport
        return orig_async_client(*args, **kwargs)

    monkeypatch.setattr(httpx, "AsyncClient", patched_async_client)

    client = GroqClient(settings=test_settings)
    chunks = []
    final_usage = None
    async for evt in client.stream_generate([{"role": "user", "content": "Hi"}]):
        if evt.delta:
            chunks.append(evt.delta)
        if evt.done:
            final_usage = evt.usage
    assert "".join(chunks) == "Policy cap $75"
    assert final_usage is not None
    assert final_usage.total_tokens == 15

    no_key_settings = test_settings.model_copy(update={"groq_api_key": ""})
    no_key_client = GroqClient(settings=no_key_settings)
    with pytest.raises(ExternalServiceError):
        await no_key_client.generate([{"role": "user", "content": "Hi"}])
