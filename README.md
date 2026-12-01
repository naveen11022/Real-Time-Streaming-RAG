# Real-Time Streaming RAG System

An event-driven, bitemporal Retrieval-Augmented Generation (RAG) platform built with **FastAPI**, **Apache Kafka (KRaft)**, **PostgreSQL**, **Qdrant**, **Redis**, **SentenceTransformers**, **Groq**, and **React + TypeScript + Tailwind + Recharts**.

## Key Capabilities

- **Continuous Asynchronous PDF Ingestion**: FastAPI immediately persists metadata + an outbox event inside a PostgreSQL transaction and returns `202 Accepted` with a job ID.
- **Transactional Outbox & At-Least-Once Kafka Delivery**: Independent outbox relay publishes per-document ordered events (`partition_key = document_id`) to `document-events`. Consumers commit offsets only after durable state transitions, with exponential retry, `document-failed`, and `document-dlq`.
- **Incremental Vector Indexing**: SHA-256 content-hash diffing reuses unchanged chunk vectors from Qdrant and embeds only new or modified chunks.
- **Atomic Zero-Downtime Version Activation**: New versions are indexed in `PROCESSING` state while queries continue hitting the `ACTIVE` version; activation flips atomically in a single locked transaction.
- **Bitemporal Knowledge Reasoning**: Tracks both **Valid Time** (`valid_from`, `valid_until`) and **Transaction Time** (`recorded_at`), enabling current, historical point-in-time, system-knowledge, supersession, and outdated-policy queries.
- **Grounded Groq LLM Responses**: Supports non-streaming and SSE streaming responses with strict context-only grounding, inline citations, token usage tracking, and Redis epoch-invalidated query caching.

## Documentation

- [Architecture Overview](docs/architecture.md)
- [Database Schema & ERD](docs/database.md)
- [Kafka Event Flow & Reliability](docs/event-flow.md)
- [REST API Specification](docs/api.md)

## Quick Start (Docker Compose)

1. Copy the environment template and configure your Groq API key:

```bash
cp .env.example .env
# Edit .env and set GROQ_API_KEY=...
```

2. Build and start the entire stack (PostgreSQL, Redis, Qdrant, Kafka KRaft, FastAPI API, Ingestion Worker, React Dashboard):

```bash
docker compose up --build
```

3. Access the services:
   - **Dashboard**: `http://localhost:5173`
   - **FastAPI Docs (Swagger)**: `http://localhost:8000/docs`
   - **Health / Readiness / Metrics**: `http://localhost:8000/health`, `/ready`, `/metrics`

## Local Development & Automated Tests

### Backend Tests

```bash
cd backend
python -m pytest -v
```

### Frontend Type-Check & Build

```bash
cd frontend
npm install
npm run build
```

## Notes on Consistency & Delivery Guarantees

- The system guarantees **at-least-once Kafka delivery** combined with **idempotent PostgreSQL (`event_id` deduplication) and Qdrant (deterministic UUIDv5 point IDs) side effects**, rather than claiming distributed 2PC exactly-once semantics across heterogeneous stores.
- API servers and ingestion workers are completely independent processes and can be restarted or scaled separately without losing committed knowledge.
