# Real-Time Streaming RAG System Architecture

## 1. Overview

This system is an event-driven, bitemporal Retrieval-Augmented Generation (RAG) platform built for continuous PDF knowledge ingestion, incremental vector indexing, historical/current temporal reasoning, and grounded LLM generation.

API servers and ingestion workers are independently deployable processes connected via PostgreSQL (state & transactional outbox) and Apache Kafka (event streaming).

## 2. System Topology

```mermaid
flowchart LR
    UI["React + TypeScript Dashboard"] -->|REST / SSE| API["FastAPI Server"]
    API -->|Metadata + Outbox Tx| PG[("PostgreSQL")]
    API -->|Cache / Invalidation| REDIS[("Redis")]
    API -->|Similarity + Metadata Filter| QDRANT[("Qdrant")]
    API -->|Grounded Generation| OR["Groq API"]

    OUTBOX["Outbox Relay Worker"] -->|Poll PENDING| PG
    OUTBOX -->|Produce key=document_id| KAFKA["Apache Kafka (KRaft)"]

    KAFKA -->|Consume document-events| WORKER["Ingestion Worker"]
    WORKER -->|PyMuPDF + Chunk + Hash| WORKER
    WORKER -->|SentenceTransformers| WORKER
    WORKER -->|Incremental Upsert| QDRANT
    WORKER -->|Atomic Activation + Audit| PG
    WORKER -->|Status / Retry / DLQ Events| KAFKA
    WORKER -->|Invalidate Query Cache| REDIS
```

## 3. Core Architectural Decisions

### 3.1 Dual-Write Prevention via Transactional Outbox
When a PDF is uploaded, updated, deleted, or reprocessed, FastAPI writes the `documents`, `document_versions`, `processing_jobs`, and `outbox_events` rows inside a **single PostgreSQL ACID transaction**. An independent outbox relay polls `outbox_events` (`FOR UPDATE SKIP LOCKED`) and publishes to Kafka using `document_id` as the partition key, marking rows `PUBLISHED` only after broker acknowledgement.

### 3.2 At-Least-Once Delivery with Idempotent Processing
We explicitly design for **at-least-once** Kafka delivery with **idempotent side effects** across PostgreSQL and Qdrant:
- Consumer commits Kafka offsets **only after** durable processing results (Qdrant upserts + PostgreSQL state transitions) succeed.
- Every Kafka event carries a deterministic or unique `event_id` recorded in `ingestion_events` with a `UNIQUE` constraint.
- Duplicate deliveries for already `COMPLETED` events are detected and safely skipped without creating duplicate chunks, vectors, or version records.
- Qdrant point IDs are deterministic UUIDv5 values derived from `(document_id, version_number, deterministic_chunk_id)`, making Qdrant upserts inherently idempotent.

### 3.3 Incremental Vector Indexing
For each new document version `vN`:
1. Extract text per page (PyMuPDF, with optional RapidOCR fallback for scanned pages).
2. Normalize/clean text and split via recursive character chunking with configurable size and overlap.
3. Compute `content_hash` (SHA-256) for each chunk and compare against the previous active version's chunks:
   - **Unchanged chunks**: copy/reuse the stored embedding from Qdrant (or re-upsert with new version payload without re-running the embedding model).
   - **Changed or added chunks**: compute new embeddings with SentenceTransformers and upsert to Qdrant.
   - **Removed chunks**: remain tagged only on older versions (`is_active=false` on the new version, preserved intact on historical versions for time-travel queries).

### 3.4 Atomic Version Activation & Zero-Downtime Queries
While `vN` is extracting, embedding, and upserting into Qdrant:
- Its version `status` stays `PROCESSING`, and its chunks have `is_active = false` in Qdrant/PostgreSQL.
- Concurrent queries filter on `status == 'ACTIVE'` (or bitemporal validity) so partially indexed versions are **never** visible to queries.
- Once all chunks are verified in Qdrant, a single PostgreSQL transaction:
  1. Acquires a row-level lock (`SELECT ... FOR UPDATE`) on the `documents` row to serialize concurrent activations.
  2. Transitions any prior `ACTIVE` version to `SUPERSEDED` (setting `superseded_by_version_id` and closing `valid_until` when not explicitly bounded).
  3. Transitions `vN` to `ACTIVE` and updates `documents.active_version`.
  4. Updates Qdrant payload flags (`is_active`) and increments the Redis cache epoch key so stale cached query results are immediately invalidated.

### 3.5 Bitemporal Knowledge Model
Every `document_version` tracks:
- **Valid Time (`valid_from`, `valid_until`)**: When the policy/document fact is effective in the real world (`valid_until IS NULL` means open-ended / still valid).
- **Transaction Time (`recorded_at`)**: When the system ingested and recorded that version.

Query-time Temporal Intent Detection classifies questions into:
- `CURRENT`: Latest active/valid knowledge (`valid_from <= now` and (`valid_until IS NULL` or `valid_until > now`)).
- `AS_OF_VALID`: Historical point-in-time query ("What was the policy on Feb 10, 2026?") filtering `valid_from <= T < valid_until` (or latest valid version at `T`).
- `AS_OF_SYSTEM` / `KNOWLEDGE_AT`: System transaction-time query ("What did the system know on Jan 15, 2026?") filtering `recorded_at <= T`.
- `HISTORY` / `CHANGE_TRACKING`: Multi-version comparison ("When did this policy change?", "What superseded the previous version?", "Which information is outdated?").

### 3.6 LLM Provider Abstraction
`BaseLLMClient` defines `generate()` and `stream_generate()` returning structured completions + token usage. `GroqClient` implements this using Groq's OpenAI-compatible HTTP endpoints (`https://api.groq.com/openai/v1/chat/completions`) via `httpx` with exponential retry, timeout handling, and strict citation/temporal grounding prompts.
