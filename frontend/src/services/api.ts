import type {
  Citation,
  DocumentListResponse,
  DocumentUploadResponse,
  DocumentVersion,
  IngestionEventListResponse,
  IngestionMetrics,
  ProcessingJob,
  QueryResponse,
  ReadinessResponse,
  TemporalAnalysis,
  TemporalCurrentResponse,
  TemporalTimelineResponse,
  TokenUsage,
} from "../types/api";

const API_BASE = import.meta.env.VITE_API_BASE_URL || "";

async function apiFetch<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`${API_BASE}${path}`, init);
  if (!res.ok) {
    let msg = `HTTP ${res.status}`;
    try {
      const errBody = await res.json();
      msg = errBody?.error?.message || errBody?.detail || msg;
    } catch {
      // ignore non-json body
    }
    throw new Error(msg);
  }
  return res.json() as Promise<T>;
}

export const apiClient = {
  getMetrics(): Promise<IngestionMetrics> {
    return apiFetch("/api/v1/ingestion/metrics");
  },
  async getReadiness(): Promise<ReadinessResponse> {
    const res = await fetch(`${API_BASE}/ready`);
    return res.json() as Promise<ReadinessResponse>;
  },
  listDocuments(page = 1, pageSize = 50): Promise<DocumentListResponse> {
    return apiFetch(`/api/v1/documents?page=${page}&page_size=${pageSize}`);
  },
  getDocumentVersions(documentId: string): Promise<DocumentVersion[]> {
    return apiFetch(`/api/v1/documents/${encodeURIComponent(documentId)}/versions`);
  },
  uploadDocument(formData: FormData): Promise<DocumentUploadResponse> {
    return apiFetch("/api/v1/documents/upload", {
      method: "POST",
      body: formData,
    });
  },
  reprocessDocument(documentId: string): Promise<DocumentUploadResponse> {
    return apiFetch(
      `/api/v1/documents/${encodeURIComponent(documentId)}/reprocess`,
      { method: "POST" }
    );
  },
  deleteDocument(documentId: string): Promise<{ message: string }> {
    return apiFetch(`/api/v1/documents/${encodeURIComponent(documentId)}`, {
      method: "DELETE",
    });
  },
  getJob(jobId: string): Promise<ProcessingJob> {
    return apiFetch(`/api/v1/ingestion/jobs/${encodeURIComponent(jobId)}`);
  },
  listEvents(params?: {
    page?: number;
    pageSize?: number;
    status?: string;
    eventType?: string;
  }): Promise<IngestionEventListResponse> {
    const qs = new URLSearchParams();
    qs.set("page", String(params?.page ?? 1));
    qs.set("page_size", String(params?.pageSize ?? 50));
    if (params?.status) qs.set("status", params.status);
    if (params?.eventType) qs.set("event_type", params.eventType);
    return apiFetch(`/api/v1/ingestion/events?${qs.toString()}`);
  },
  query(body: {
    query: string;
    document_id?: string | null;
    as_of_valid?: string | null;
    as_of_system?: string | null;
    temporal_mode?: string;
    top_k?: number;
  }): Promise<QueryResponse> {
    return apiFetch("/api/v1/query", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
  },
  async streamQuery(
    body: {
      query: string;
      document_id?: string | null;
      as_of_valid?: string | null;
      as_of_system?: string | null;
      temporal_mode?: string;
      top_k?: number;
    },
    handlers: {
      onMetadata: (meta: {
        temporal_analysis: TemporalAnalysis;
        citations: Citation[];
        insufficient_context: boolean;
      }) => void;
      onToken: (delta: string) => void;
      onDone: (done: { model: string; usage: TokenUsage; latency_ms: number }) => void;
    }
  ): Promise<void> {
    const res = await fetch(`${API_BASE}/api/v1/query/stream`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    if (!res.ok || !res.body) {
      throw new Error(`Streaming failed with HTTP ${res.status}`);
    }
    const reader = res.body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";

    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      const lines = buffer.split("\n\n");
      buffer = lines.pop() ?? "";
      for (const block of lines) {
        const line = block
          .split("\n")
          .find((l) => l.startsWith("data:"));
        if (!line) continue;
        const jsonStr = line.slice(5).trim();
        if (!jsonStr) continue;
        const evt = JSON.parse(jsonStr);
        if (evt.type === "metadata") {
          handlers.onMetadata(evt);
        } else if (evt.type === "token") {
          handlers.onToken(evt.delta || "");
        } else if (evt.type === "done") {
          handlers.onDone(evt);
        }
      }
    }
  },
  getTemporalHistory(documentId: string): Promise<TemporalTimelineResponse> {
    return apiFetch(`/api/v1/temporal/history/${encodeURIComponent(documentId)}`);
  },
  getTemporalCurrent(
    documentId: string,
    at?: string
  ): Promise<TemporalCurrentResponse> {
    const qs = at ? `?at=${encodeURIComponent(at)}` : "";
    return apiFetch(
      `/api/v1/temporal/current/${encodeURIComponent(documentId)}${qs}`
    );
  },
};
