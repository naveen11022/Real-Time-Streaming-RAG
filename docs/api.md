# REST API Specification

Base prefix: `/api/v1` (except system probes `/health`, `/ready`, `/metrics`).

## Documents

- `POST /api/v1/documents/upload`
  - Multipart form: `file` (PDF), optional `document_id` (external slug for updates), `title`, `valid_from` (ISO-8601), `valid_until` (ISO-8601).
  - Validates PDF magic header (`%PDF-`) / extension and max file size.
  - Creates new document or increments `latest_version` on existing document, writes file to shared storage, creates `processing_jobs` + `outbox_events` atomically.
  - Returns `202 Accepted` with `{ document_id, external_id, version, job_id, status }`.
- `GET /api/v1/documents`
  - Query params: `page` (default 1), `page_size` (default 20), `include_deleted` (bool).
  - Returns paginated document list with active/latest version info.
- `GET /api/v1/documents/{document_id}`
  - Accepts UUID or `external_id`. Returns document details and active version metadata.
- `GET /api/v1/documents/{document_id}/versions`
  - Returns all versions ordered by `version_number DESC`, including `valid_from`, `valid_until`, `recorded_at`, `status`, chunk count, and `superseded_by_version_id`.
- `POST /api/v1/documents/{document_id}/reprocess`
  - Triggers reprocessing of the latest (or specified) version via outbox -> Kafka.
- `DELETE /api/v1/documents/{document_id}`
  - Soft-deletes document in PostgreSQL and emits `DOCUMENT_DELETED` event via outbox so worker marks vectors inactive and invalidates cache.

## Ingestion & Monitoring

- `GET /api/v1/ingestion/jobs/{job_id}`
  - Returns detailed job status, chunk reuse stats, latencies, and error details.
- `GET /api/v1/ingestion/events`
  - Query params: `page`, `page_size`, `status`, `document_id`, `event_type`.
  - Returns paginated Kafka ingestion events for the Live Event Monitor.
- `GET /api/v1/ingestion/metrics`
  - Returns aggregated KPIs: total documents, total versions, total active chunks, events processed, failed/DLQ events, average ingestion latency, average embedding latency, average query latency, and knowledge base readiness status.

## Query & RAG

- `POST /api/v1/query`
  - Body: `{ query: string, document_id?: string, as_of_valid?: datetime, as_of_system?: datetime, temporal_mode?: "auto"|"current"|"historical"|"system_knowledge"|"history", top_k?: int, score_threshold?: float }`.
  - Detects temporal intent, checks Redis cache (keyed by normalized query + filters + cache epoch), embeds query, searches Qdrant with bitemporal metadata filter, calls Groq LLM, and returns grounded answer, citations, detected temporal intent, and token usage.
- `POST /api/v1/query/stream`
  - Same request body, returns Server-Sent Events (`text/event-stream`) streaming metadata/citations, answer tokens, and completion usage stats.

## Temporal Explorer

- `GET /api/v1/temporal/history/{document_id}`
  - Returns full bitemporal timeline for a document, including supersession chain, validity intervals, outdated flags, and diff summary between versions.
- `GET /api/v1/temporal/current/{document_id}`
  - Query param optional `at` (ISO-8601 timestamp). Returns the version valid at `at` (defaults to current UTC time).

## System

- `GET /health` — Liveness probe.
- `GET /ready` — Readiness probe verifying PostgreSQL, Qdrant, and Redis connectivity.
- `GET /metrics` — Prometheus-compatible text metrics (`text/plain`).
