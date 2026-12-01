from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncIterator
from datetime import datetime, timezone

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings, get_settings
from app.core.exceptions import ExternalServiceError
from app.embeddings.provider import BaseEmbeddingProvider
from app.llm.client import BaseLLMClient
from app.llm.prompts import build_rag_messages
from app.models.documents import Document, DocumentVersion
from app.schemas.query import (
    Citation,
    QueryRequest,
    QueryResponse,
    TemporalAnalysis,
    TemporalIntent,
    TokenUsage,
)
from app.services.cache import RedisCacheService
from app.temporal.engine import TemporalReasoningEngine, ensure_utc
from app.vectorstore.qdrant_store import QdrantVectorStore, RetrievedChunk


def _payload_to_citation(chunk: RetrievedChunk) -> Citation:
    p = chunk.payload
    valid_from = datetime.fromisoformat(p["valid_from_iso"])
    valid_until = (
        datetime.fromisoformat(p["valid_until_iso"])
        if p.get("valid_until_iso")
        else None
    )
    recorded_at = datetime.fromisoformat(p["recorded_at_iso"])
    text = str(p.get("content_text", ""))
    return Citation(
        document_id=str(p.get("document_id", "")),
        external_id=str(p.get("external_id", "")),
        title=str(p.get("title", "")),
        version_number=int(p.get("version_number", 1)),
        page_number=int(p.get("page_number", 1)),
        chunk_index=int(p.get("chunk_index", 0)),
        deterministic_chunk_id=str(p.get("deterministic_chunk_id", "")),
        score=round(chunk.score, 4),
        valid_from=valid_from,
        valid_until=valid_until,
        recorded_at=recorded_at,
        version_status=str(p.get("version_status", "ACTIVE")),
        excerpt=text[:300] + ("..." if len(text) > 300 else ""),
    )


class RAGRetrievalEngine:
    """Orchestrates temporal intent detection, Qdrant filtered retrieval, caching, and LLM generation."""

    def __init__(
        self,
        embedding_provider: BaseEmbeddingProvider,
        vector_store: QdrantVectorStore,
        llm_client: BaseLLMClient,
        cache_service: RedisCacheService | None = None,
        temporal_engine: TemporalReasoningEngine | None = None,
        settings: Settings | None = None,
    ) -> None:
        self._settings = settings or get_settings()
        self._embeddings = embedding_provider
        self._vector_store = vector_store
        self._llm = llm_client
        self._cache = cache_service
        self._temporal = temporal_engine or TemporalReasoningEngine()

    async def _resolve_doc_filter(
        self, session: AsyncSession, document_id: str | None
    ) -> tuple[str | None, str | None]:
        if not document_id:
            return None, None
        doc = (
            await session.execute(
                select(Document).where(Document.external_id == document_id)
            )
        ).scalar_one_or_none()
        if doc is not None:
            return str(doc.id), None
        return document_id, None

    async def _retrieve_candidates(
        self,
        session: AsyncSession,
        req: QueryRequest,
        analysis: TemporalAnalysis,
    ) -> tuple[list[RetrievedChunk], list[Citation]]:
        doc_uuid_str, ext_id = await self._resolve_doc_filter(session, req.document_id)
        q_filter = self._temporal.build_qdrant_filter(
            analysis=analysis,
            document_id=doc_uuid_str,
            external_id=ext_id,
        )
        query_vec = await asyncio.to_thread(self._embeddings.embed_query, req.query)

        top_k = req.top_k if req.top_k is not None else self._settings.default_top_k
        score_threshold = (
            req.score_threshold
            if req.score_threshold is not None
            else self._settings.default_score_threshold
        )

        # Fetch extra candidates so post-filtering for overlapping versions preserves top_k
        raw_hits = await asyncio.to_thread(
            self._vector_store.search,
            query_vec,
            q_filter,
            max(top_k * 3, 12),
            score_threshold,
        )
        consistent_hits = self._temporal.filter_retrieved_chunks_for_consistency(
            raw_hits, analysis
        )

        # For HISTORY / SUPERSEDED / OUTDATED queries, enrich order by score & version
        if analysis.intent in (
            TemporalIntent.HISTORY,
            TemporalIntent.SUPERSEDED,
            TemporalIntent.OUTDATED,
        ):
            consistent_hits.sort(
                key=lambda h: (int(h.payload.get("version_number", 0)), h.score),
                reverse=True,
            )

        selected = consistent_hits[:top_k]

        # If a specific historical/current query returned 0 semantic hits above threshold,
        # check if there are valid chunks in DB/Qdrant only when threshold > 0; otherwise stay strict.
        citations = [_payload_to_citation(ch) for ch in selected]
        return selected, citations

    async def query(
        self, session: AsyncSession, req: QueryRequest
    ) -> QueryResponse:
        started = time.perf_counter()
        analysis = self._temporal.analyze_query(
            query=req.query,
            as_of_valid=req.as_of_valid,
            as_of_system=req.as_of_system,
            temporal_mode=req.temporal_mode,
        )

        cache_params = {
            "query": req.query.strip(),
            "document_id": req.document_id,
            "intent": analysis.intent.value,
            "target_valid": (
                analysis.target_valid_time.date().isoformat()
                if analysis.target_valid_time
                and analysis.intent != TemporalIntent.CURRENT
                else None
            ),
            "target_system": (
                analysis.target_system_time.isoformat()
                if analysis.target_system_time
                else None
            ),
            "top_k": req.top_k,
            "score_threshold": req.score_threshold,
            "model": req.model or self._settings.groq_model,
        }

        if self._cache is not None:
            cached_payload = await self._cache.get_json("rag_query", cache_params)
            if cached_payload is not None:
                resp = QueryResponse.model_validate(cached_payload)
                resp.cached = True
                resp.latency_ms = round((time.perf_counter() - started) * 1000.0, 2)
                return resp

        hits, citations = await self._retrieve_candidates(session, req, analysis)

        if not hits:
            latency_ms = round((time.perf_counter() - started) * 1000.0, 2)
            if self._cache is not None:
                await self._cache.record_query_latency(latency_ms)
            return QueryResponse(
                query=req.query,
                answer=(
                    "I could not find sufficient grounded information in the knowledge base "
                    f"matching your temporal scope ({analysis.intent.value}) to answer this question."
                ),
                temporal_analysis=analysis,
                citations=[],
                model=req.model or self._settings.groq_model,
                usage=TokenUsage(),
                cached=False,
                latency_ms=latency_ms,
                insufficient_context=True,
            )

        context_texts = [str(h.payload.get("content_text", "")) for h in hits]
        messages = build_rag_messages(
            query=req.query,
            temporal_analysis=analysis,
            citations=citations,
            context_texts=context_texts,
        )

        try:
            llm_result = await asyncio.wait_for(
                self._llm.generate(messages=messages, model=req.model),
                timeout=self._settings.query_timeout_seconds,
            )
        except asyncio.TimeoutError as exc:
            raise ExternalServiceError(
                "Query timed out waiting for LLM response.",
                status_code=504,
                error_code="QUERY_TIMEOUT",
            ) from exc

        latency_ms = round((time.perf_counter() - started) * 1000.0, 2)
        response = QueryResponse(
            query=req.query,
            answer=llm_result.content,
            temporal_analysis=analysis,
            citations=citations,
            model=llm_result.model,
            usage=llm_result.usage,
            cached=False,
            latency_ms=latency_ms,
            insufficient_context=False,
        )

        if self._cache is not None:
            await self._cache.set_json(
                "rag_query", cache_params, response.model_dump(mode="json")
            )
            await self._cache.record_query_latency(latency_ms)

        return response

    async def stream_query(
        self, session: AsyncSession, req: QueryRequest
    ) -> AsyncIterator[str]:
        """Yield Server-Sent Events (SSE) payloads for streaming RAG responses."""
        started = time.perf_counter()
        analysis = self._temporal.analyze_query(
            query=req.query,
            as_of_valid=req.as_of_valid,
            as_of_system=req.as_of_system,
            temporal_mode=req.temporal_mode,
        )
        hits, citations = await self._retrieve_candidates(session, req, analysis)

        meta_event = {
            "type": "metadata",
            "temporal_analysis": analysis.model_dump(mode="json"),
            "citations": [c.model_dump(mode="json") for c in citations],
            "insufficient_context": len(hits) == 0,
        }
        yield f"data: {json.dumps(meta_event)}\n\n"

        if not hits:
            no_answer = (
                "I could not find sufficient grounded information in the knowledge base "
                f"matching your temporal scope ({analysis.intent.value}) to answer this question."
            )
            yield f"data: {json.dumps({'type': 'token', 'delta': no_answer})}\n\n"
            done_event = {
                "type": "done",
                "model": req.model or self._settings.groq_model,
                "usage": TokenUsage().model_dump(),
                "latency_ms": round((time.perf_counter() - started) * 1000.0, 2),
            }
            yield f"data: {json.dumps(done_event)}\n\n"
            return

        context_texts = [str(h.payload.get("content_text", "")) for h in hits]
        messages = build_rag_messages(
            query=req.query,
            temporal_analysis=analysis,
            citations=citations,
            context_texts=context_texts,
        )

        final_model = req.model or self._settings.groq_model
        final_usage = TokenUsage()

        async for evt in self._llm.stream_generate(messages=messages, model=req.model):
            if evt.model:
                final_model = evt.model
            if evt.delta:
                yield f"data: {json.dumps({'type': 'token', 'delta': evt.delta})}\n\n"
            if evt.done:
                if evt.usage:
                    final_usage = evt.usage
                break

        latency_ms = round((time.perf_counter() - started) * 1000.0, 2)
        if self._cache is not None:
            await self._cache.record_query_latency(latency_ms)

        done_event = {
            "type": "done",
            "model": final_model,
            "usage": final_usage.model_dump(),
            "latency_ms": latency_ms,
        }
        yield f"data: {json.dumps(done_event)}\n\n"
