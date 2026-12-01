export interface DocumentVersion {
  id: string;
  document_id: string;
  version_number: number;
  filename?: string | null;
  file_path: string;
  file_checksum: string;
  file_size_bytes: number;
  page_count: number;
  valid_from: string;
  valid_until: string | null;
  recorded_at: string;
  status: string;
  superseded_by_version_id?: string | null;
  error_message?: string | null;
  chunk_count: number;
  active_chunk_count: number;
  created_at: string;
  updated_at: string;
}

export interface DocumentItem {
  id: string;
  external_id: string;
  title: string;
  filename: string;
  content_type: string;
  latest_version: number;
  active_version: number | null;
  is_deleted: boolean;
  created_at: string;
  updated_at: string;
  active_version_details?: DocumentVersion | null;
}

export interface DocumentListResponse {
  items: DocumentItem[];
  total: number;
  page: number;
  page_size: number;
}

export interface DocumentUploadResponse {
  document_id: string;
  external_id: string;
  title: string;
  filename: string;
  version: number;
  job_id: string;
  status: string;
  file_checksum: string;
  valid_from: string;
  valid_until: string | null;
  message: string;
}

export interface ProcessingJob {
  id: string;
  document_id: string;
  version_id: string | null;
  job_type: string;
  status: string;
  attempt_count: number;
  max_attempts: number;
  total_chunks: number;
  embedded_chunks: number;
  reused_chunks: number;
  deactivated_chunks: number;
  latency_ms: number | null;
  embedding_latency_ms: number | null;
  error_message: string | null;
  started_at: string | null;
  completed_at: string | null;
  created_at: string;
}

export interface IngestionEventItem {
  id: string;
  event_id: string;
  event_type: string;
  document_id: string | null;
  version_number: number | null;
  job_id: string | null;
  topic: string;
  partition: number | null;
  offset: number | null;
  status: string;
  retry_count: number;
  error_message: string | null;
  received_at: string;
  processed_at: string | null;
}

export interface IngestionEventListResponse {
  items: IngestionEventItem[];
  total: number;
  page: number;
  page_size: number;
}

export interface IngestionMetrics {
  total_documents: number;
  total_versions: number;
  active_versions: number;
  total_indexed_chunks: number;
  events_processed: number;
  failed_events: number;
  dlq_events: number;
  avg_ingestion_latency_ms: number;
  avg_embedding_latency_ms: number;
  avg_query_latency_ms: number;
  knowledge_base_status: string;
  qdrant_points_count: number | null;
  cache_enabled: boolean;
}

export interface ReadinessResponse {
  status: string;
  checks: {
    postgres: string;
    qdrant: string;
    redis: string;
  };
}

export interface TemporalAnalysis {
  intent: string;
  target_valid_time: string | null;
  target_system_time: string | null;
  extracted_date_text: string | null;
  explanation: string;
}

export interface Citation {
  document_id: string;
  external_id: string;
  title: string;
  version_number: number;
  page_number: number;
  chunk_index: number;
  deterministic_chunk_id: string;
  score: number;
  valid_from: string;
  valid_until: string | null;
  recorded_at: string;
  version_status: string;
  excerpt: string;
}

export interface TokenUsage {
  prompt_tokens: number;
  completion_tokens: number;
  total_tokens: number;
}

export interface QueryResponse {
  query: string;
  answer: string;
  temporal_analysis: TemporalAnalysis;
  citations: Citation[];
  model: string;
  usage: TokenUsage;
  cached: boolean;
  latency_ms: number;
  insufficient_context: boolean;
}

export interface TemporalVersionEntry {
  version_id: string;
  version_number: number;
  status: string;
  valid_from: string;
  valid_until: string | null;
  recorded_at: string;
  superseded_by_version_id: string | null;
  superseded_by_version_number: number | null;
  is_outdated: boolean;
  is_currently_valid: boolean;
  chunk_count: number;
  file_checksum: string;
  summary_preview: string;
}

export interface VersionChangeSummary {
  from_version: number;
  to_version: number;
  changed_at: string;
  added_chunks: number;
  removed_chunks: number;
  reused_chunks: number;
}

export interface TemporalTimelineResponse {
  document_id: string;
  external_id: string;
  title: string;
  active_version: number | null;
  versions: TemporalVersionEntry[];
  changes: VersionChangeSummary[];
}

export interface TemporalCurrentResponse {
  document_id: string;
  external_id: string;
  title: string;
  reference_time: string;
  selected_version: TemporalVersionEntry | null;
  message: string;
}
