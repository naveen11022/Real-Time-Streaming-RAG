import React, { useCallback } from "react";
import { RefreshCw } from "lucide-react";
import { MetricCard } from "../components/MetricCard";
import { StatusBadge } from "../components/StatusBadge";
import { usePolling } from "../hooks/usePolling";
import { apiClient } from "../services/api";

export const OverviewPage: React.FC = () => {
  const fetchMetrics = useCallback(() => apiClient.getMetrics(), []);
  const fetchReady = useCallback(() => apiClient.getReadiness(), []);
  const fetchEvents = useCallback(
    () => apiClient.listEvents({ page: 1, pageSize: 8 }),
    []
  );

  const metrics = usePolling(fetchMetrics, 5000);
  const readiness = usePolling(fetchReady, 10000);
  const events = usePolling(fetchEvents, 5000);

  const m = metrics.data;
  const r = readiness.data;

  return (
    <div className="space-y-6">
      <div className="flex items-center justify-between">
        <div>
          <h1 className="text-xl font-semibold text-slate-900">
            System Overview
          </h1>
          <p className="text-sm text-slate-500">
            Real-time Kafka ingestion, Qdrant vector state, and service health
          </p>
        </div>
        <button
          onClick={() => {
            void metrics.refresh();
            void readiness.refresh();
            void events.refresh();
          }}
          className="inline-flex items-center gap-2 px-3 py-1.5 text-sm font-medium bg-white border border-slate-300 rounded-md hover:bg-slate-50"
        >
          <RefreshCw className="w-4 h-4" />
          Refresh
        </button>
      </div>

      {metrics.error && (
        <div className="p-3 bg-rose-50 border border-rose-200 rounded-md text-sm text-rose-700">
          Failed to load metrics: {metrics.error}
        </div>
      )}

      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
        <MetricCard
          label="Total Documents"
          value={m?.total_documents ?? "—"}
          sublabel={`${m?.active_versions ?? 0} active versions`}
        />
        <MetricCard
          label="Total Versions"
          value={m?.total_versions ?? "—"}
          sublabel="Bitemporal revisions tracked"
        />
        <MetricCard
          label="Indexed Chunks"
          value={m?.total_indexed_chunks ?? "—"}
          sublabel={`Qdrant points: ${m?.qdrant_points_count ?? "—"}`}
          accent="success"
        />
        <MetricCard
          label="Knowledge Base"
          value={m?.knowledge_base_status ?? "—"}
          sublabel={m?.cache_enabled ? "Redis cache active" : "Cache disabled"}
          accent={
            m?.knowledge_base_status === "READY"
              ? "success"
              : m?.knowledge_base_status === "DEGRADED"
              ? "danger"
              : "default"
          }
        />
      </div>

      <div className="grid grid-cols-1 sm:grid-cols-3 gap-4">
        <MetricCard
          label="Kafka Events Processed"
          value={m?.events_processed ?? "—"}
          accent="success"
        />
        <MetricCard
          label="Failed / DLQ Events"
          value={`${m?.failed_events ?? 0} / ${m?.dlq_events ?? 0}`}
          sublabel="Transient failures / Dead Letter Queue"
          accent={(m?.dlq_events ?? 0) > 0 ? "danger" : "default"}
        />
        <MetricCard
          label="Avg Ingestion Latency"
          value={m ? `${m.avg_ingestion_latency_ms.toFixed(1)} ms` : "—"}
          sublabel={
            m ? `Embedding avg: ${m.avg_embedding_latency_ms.toFixed(1)} ms` : undefined
          }
        />
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-3 gap-6">
        <div className="bg-white border border-slate-200 rounded-lg p-4 shadow-sm">
          <h2 className="text-sm font-semibold text-slate-900 mb-3">
            Infrastructure Readiness
          </h2>
          <div className="space-y-2.5 text-sm">
            <div className="flex items-center justify-between py-1 border-b border-slate-100">
              <span className="text-slate-600">PostgreSQL Registry</span>
              <StatusBadge value={r?.checks?.postgres ?? "unknown"} />
            </div>
            <div className="flex items-center justify-between py-1 border-b border-slate-100">
              <span className="text-slate-600">Qdrant Vector DB</span>
              <StatusBadge value={r?.checks?.qdrant ?? "unknown"} />
            </div>
            <div className="flex items-center justify-between py-1">
              <span className="text-slate-600">Redis Cache</span>
              <StatusBadge value={r?.checks?.redis ?? "unknown"} />
            </div>
          </div>
        </div>

        <div className="lg:col-span-2 bg-white border border-slate-200 rounded-lg p-4 shadow-sm">
          <h2 className="text-sm font-semibold text-slate-900 mb-3">
            Recent Kafka Ingestion Activity
          </h2>
          <div className="overflow-x-auto">
            <table className="w-full text-sm">
              <thead>
                <tr className="text-left text-xs uppercase text-slate-500 border-b border-slate-200">
                  <th className="pb-2 pr-3">Event Type</th>
                  <th className="pb-2 pr-3">Version</th>
                  <th className="pb-2 pr-3">Status</th>
                  <th className="pb-2">Received</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100">
                {(events.data?.items ?? []).length === 0 ? (
                  <tr>
                    <td colSpan={4} className="py-4 text-center text-slate-500">
                      No ingestion events recorded yet. Upload a PDF to begin.
                    </td>
                  </tr>
                ) : (
                  events.data?.items.map((ev) => (
                    <tr key={ev.id}>
                      <td className="py-2 pr-3 font-medium text-slate-800">
                        {ev.event_type}
                      </td>
                      <td className="py-2 pr-3 text-slate-600">
                        {ev.version_number ? `v${ev.version_number}` : "—"}
                      </td>
                      <td className="py-2 pr-3">
                        <StatusBadge value={ev.status} />
                      </td>
                      <td className="py-2 text-xs text-slate-500">
                        {new Date(ev.received_at).toLocaleString()}
                      </td>
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>
        </div>
      </div>
    </div>
  );
};
