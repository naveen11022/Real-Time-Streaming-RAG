# Kafka Event Flow, Outbox & Reliability Design

## 1. Kafka Topics

| Topic | Producer | Consumer | Purpose |
|---|---|---|---|
| `document-events` | Outbox Relay | Ingestion Worker | Primary ingestion commands (`DOCUMENT_CREATED`, `DOCUMENT_UPDATED`, `DOCUMENT_REPROCESSED`, `DOCUMENT_DELETED`) |
| `document-processing` | Ingestion Worker | Monitor / UI / Audit | Stage progress notifications (`EXTRACTION_STARTED`, `CHUNKING_COMPLETED`, `EMBEDDING_COMPLETED`) |
| `document-indexed` | Outbox Relay / Worker | Cache Invalidator / Audit | Durable activation confirmation (`DOCUMENT_INDEXED`, `DOCUMENT_VERSION_ACTIVATED`) |
| `document-failed` | Ingestion Worker | Retry / Alerting | Transient or terminal processing failure notifications (`DOCUMENT_FAILED`, `RETRY_SCHEDULED`) |
| `document-dlq` | Ingestion Worker | Ops / Manual Replay | Poison-pill events after exhausting `max_attempts` (`DOCUMENT_DLQ`) |

All topics use `document_id` (the document UUID / external ID string) as the Kafka message key so all events for a given document land on the same partition in strict chronological order.

## 2. Event Envelope Schema

```json
{
  "event_id": "550e8400-e29b-41d4-a716-446655440000",
  "event_type": "DOCUMENT_UPDATED",
  "document_id": "doc_101",
  "version": 2,
  "timestamp": "2026-12-01T05:30:00Z",
  "retry_count": 0,
  "payload": {
    "document_uuid": "9c2e...",
    "version_id": "4b1a...",
    "job_id": "7f9d...",
    "file_path": "storage/doc_101/v2/policy.pdf",
    "file_checksum": "sha256:...",
    "valid_from": "2026-12-01T00:00:00Z",
    "valid_until": null
  }
}
```

## 3. Transactional Outbox Flow

1. FastAPI receives upload/update/delete/reprocess request.
2. Within a single PostgreSQL transaction:
   - Saves/updates `documents`, `document_versions`, and `processing_jobs`.
   - Inserts a `PENDING` record into `outbox_events`.
3. FastAPI returns `202 Accepted` immediately with `{ document_id, version, job_id, status: "QUEUED" }`.
4. Outbox Relay polls `outbox_events` where `status = 'PENDING'` and `(next_retry_at IS NULL OR next_retry_at <= NOW())` using `SELECT ... FOR UPDATE SKIP LOCKED`.
5. Relay publishes to Kafka (`key=partition_key`), awaits broker ACK, and marks `outbox_events.status = 'PUBLISHED'`. On publish failure, increments `retry_count` and sets exponential `next_retry_at`.

## 4. Consumer Idempotency, Retries & DLQ

1. Worker receives message from `document-events` (`enable_auto_commit=False`).
2. Checks `ingestion_events` by `event_id`:
   - If `status == 'COMPLETED'`, records a duplicate detection metric/log and commits offset immediately (no-op).
   - Otherwise inserts/updates `ingestion_events` with `status = 'PROCESSING'`.
3. Executes pipeline:
   - Extract PDF pages -> Clean -> Chunk -> Compute SHA-256 `content_hash`.
   - Load previous active version's chunk hashes from PostgreSQL.
   - Reuse embeddings for matching `content_hash` chunks; compute embeddings only for changed/new chunks.
   - Upsert vectors into Qdrant with deterministic `point_id = uuid5(NAMESPACE_DNS, f"{document_id}:{version}:{deterministic_chunk_id}")`.
   - Run atomic PostgreSQL transaction locking `documents` row, marking prior active version `SUPERSEDED`, marking new version `ACTIVE`, updating `documents.active_version`, and updating job metrics.
   - Invalidate Redis query cache epoch and emit `DOCUMENT_INDEXED`.
4. **Failure handling**:
   - On exception, PostgreSQL rolls back partial version activation (`version.status` stays `FAILED` or `PROCESSING`, prior active version remains untouched and serving traffic).
   - Worker publishes `DOCUMENT_FAILED` to `document-failed`.
   - If `retry_count < max_retries`, applies exponential backoff (`base_delay * 2 ** retry_count`) and re-enqueues or retries.
   - Once `retry_count >= max_retries`, marks `processing_jobs.status = 'DLQ'`, `ingestion_events.status = 'DLQ'`, publishes original envelope + error metadata to `document-dlq`, and commits the offset so the consumer group does not poison-loop indefinitely.
