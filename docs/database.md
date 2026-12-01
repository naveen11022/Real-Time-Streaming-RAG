# Database Schema & Entity-Relationship Diagram

PostgreSQL 16 stores all relational metadata, bitemporal version history, chunk lineage, ingestion audit logs, job tracking, and the transactional outbox. Vector embeddings reside exclusively in Qdrant.

## Entity-Relationship Diagram

```mermaid
erDiagram
    DOCUMENTS ||--o{ DOCUMENT_VERSIONS : has
    DOCUMENTS ||--o{ DOCUMENT_CHUNKS : owns
    DOCUMENTS ||--o{ PROCESSING_JOBS : triggers
    DOCUMENTS ||--o{ INGESTION_EVENTS : logs
    DOCUMENT_VERSIONS ||--o{ DOCUMENT_CHUNKS : contains
    DOCUMENT_VERSIONS ||--o{ PROCESSING_JOBS : tracks
    PROCESSING_JOBS ||--o{ INGESTION_EVENTS : correlates

    DOCUMENTS {
        uuid id PK
        string external_id UK
        string title
        string filename
        string content_type
        int latest_version
        int active_version
        boolean is_deleted
        timestamptz deleted_at
        timestamptz created_at
        timestamptz updated_at
    }

    DOCUMENT_VERSIONS {
        uuid id PK
        uuid document_id FK
        int version_number
        string file_path
        string file_checksum
        bigint file_size_bytes
        int page_count
        timestamptz valid_from
        timestamptz valid_until
        timestamptz recorded_at
        string status
        uuid superseded_by_version_id FK
        text error_message
        jsonb metadata_json
        timestamptz created_at
        timestamptz updated_at
    }

    DOCUMENT_CHUNKS {
        uuid id PK
        uuid document_id FK
        uuid version_id FK
        int chunk_index
        int page_number
        string deterministic_chunk_id
        uuid qdrant_point_id
        string content_hash
        text content_text
        int char_count
        int token_count
        string embedding_model
        boolean is_active
        int reused_from_version
        jsonb metadata_json
        timestamptz created_at
    }

    PROCESSING_JOBS {
        uuid id PK
        uuid document_id FK
        uuid version_id FK
        string job_type
        string status
        int attempt_count
        int max_attempts
        int total_chunks
        int embedded_chunks
        int reused_chunks
        int deactivated_chunks
        float latency_ms
        float embedding_latency_ms
        text error_message
        timestamptz started_at
        timestamptz completed_at
        timestamptz created_at
        timestamptz updated_at
    }

    INGESTION_EVENTS {
        uuid id PK
        string event_id UK
        string event_type
        uuid document_id FK
        int version_number
        uuid job_id FK
        string topic
        int partition
        bigint offset
        string status
        int retry_count
        jsonb payload_json
        text error_message
        timestamptz received_at
        timestamptz processed_at
    }

    OUTBOX_EVENTS {
        uuid id PK
        string aggregate_type
        string aggregate_id
        string event_id UK
        string event_type
        string topic
        string partition_key
        jsonb payload_json
        string status
        int retry_count
        timestamptz next_retry_at
        timestamptz published_at
        text error_message
        timestamptz created_at
    }
```

## Table Details & Constraints

1. **`documents`**:
   - Unique index on `external_id`.
   - `active_version` nullable until the first version passes validation & atomic activation.
2. **`document_versions`**:
   - Unique constraint `(document_id, version_number)`.
   - Composite bitemporal index `(document_id, status, valid_from, valid_until)` and `(recorded_at)`.
   - Self-referential FK `superseded_by_version_id -> document_versions.id`.
3. **`document_chunks`**:
   - Unique constraint `(version_id, deterministic_chunk_id)`.
   - Index on `(document_id, content_hash)` for fast O(1) incremental diffing against prior versions.
   - Index on `(version_id, is_active)`.
4. **`processing_jobs`**:
   - Index on `(document_id, created_at)` and `(status)`.
5. **`ingestion_events`**:
   - Unique constraint on `event_id` for idempotent deduplication.
   - Index on `(document_id, received_at)` and `(status, received_at)`.
6. **`outbox_events`**:
   - Partial/composite index on `(status, next_retry_at, created_at)` for fast `SKIP LOCKED` relay polling.
