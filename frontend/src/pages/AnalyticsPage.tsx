import React, { useCallback } from "react";
import {
  Bar,
  BarChart,
  CartesianGrid,
  Cell,
  Pie,
  PieChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { MetricCard } from "../components/MetricCard";
import { usePolling } from "../hooks/usePolling";
import { apiClient } from "../services/api";

const PIE_COLORS = ["#059669", "#0284c7", "#e11d48", "#b91c1c", "#64748b"];

export const AnalyticsPage: React.FC = () => {
  const fetchMetrics = useCallback(() => apiClient.getMetrics(), []);
  const fetchEvents = useCallback(
    () => apiClient.listEvents({ page: 1, pageSize: 100 }),
    []
  );

  const metrics = usePolling(fetchMetrics, 5000);
  const events = usePolling(fetchEvents, 5000);

  const m = metrics.data;
  const eventList = events.data?.items ?? [];

  const statusCounts = Object.entries(
    eventList.reduce<Record<string, number>>((acc, ev) => {
      acc[ev.status] = (acc[ev.status] || 0) + 1;
      return acc;
    }, {})
  ).map(([name, value]) => ({ name, value }));

  const latencyChartData = [
    { name: "Ingestion Avg", ms: m?.avg_ingestion_latency_ms ?? 0 },
    { name: "Embedding Avg", ms: m?.avg_embedding_latency_ms ?? 0 },
    { name: "Query Avg", ms: m?.avg_query_latency_ms ?? 0 },
  ];

  const totalEvents =
    (m?.events_processed ?? 0) + (m?.failed_events ?? 0) + (m?.dlq_events ?? 0);
  const failedRate =
    totalEvents > 0
      ? (((m?.failed_events ?? 0) + (m?.dlq_events ?? 0)) / totalEvents) * 100
      : 0;

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold text-slate-900">
          Pipeline &amp; Retrieval Analytics
        </h1>
        <p className="text-sm text-slate-500">
          Throughput, embedding efficiency, query latency, and event error rates
        </p>
      </div>

      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
        <MetricCard
          label="Avg Ingestion Latency"
          value={m ? `${m.avg_ingestion_latency_ms.toFixed(1)} ms` : "—"}
        />
        <MetricCard
          label="Avg Embedding Latency"
          value={m ? `${m.avg_embedding_latency_ms.toFixed(1)} ms` : "—"}
        />
        <MetricCard
          label="Avg Query Latency"
          value={m ? `${m.avg_query_latency_ms.toFixed(1)} ms` : "—"}
        />
        <MetricCard
          label="Failed / DLQ Rate"
          value={`${failedRate.toFixed(1)}%`}
          accent={failedRate > 5 ? "danger" : "success"}
        />
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <div className="bg-white border border-slate-200 rounded-lg p-5 shadow-sm">
          <h2 className="text-sm font-semibold text-slate-900 mb-4">
            Stage Latency Breakdown (ms)
          </h2>
          <div className="h-72">
            <ResponsiveContainer width="100%" height="100%">
              <BarChart data={latencyChartData}>
                <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" />
                <XAxis dataKey="name" tick={{ fontSize: 12 }} />
                <YAxis tick={{ fontSize: 12 }} />
                <Tooltip />
                <Bar dataKey="ms" fill="#0284c7" radius={[4, 4, 0, 0]} />
              </BarChart>
            </ResponsiveContainer>
          </div>
        </div>

        <div className="bg-white border border-slate-200 rounded-lg p-5 shadow-sm">
          <h2 className="text-sm font-semibold text-slate-900 mb-4">
            Kafka Event Status Distribution
          </h2>
          <div className="h-72">
            {statusCounts.length === 0 ? (
              <div className="h-full flex items-center justify-center text-sm text-slate-500">
                No event telemetry recorded yet.
              </div>
            ) : (
              <ResponsiveContainer width="100%" height="100%">
                <PieChart>
                  <Pie
                    data={statusCounts}
                    dataKey="value"
                    nameKey="name"
                    cx="50%"
                    cy="50%"
                    outerRadius={90}
                    label
                  >
                    {statusCounts.map((_, i) => (
                      <Cell
                        key={i}
                        fill={PIE_COLORS[i % PIE_COLORS.length]}
                      />
                    ))}
                  </Pie>
                  <Tooltip />
                </PieChart>
              </ResponsiveContainer>
            )}
          </div>
        </div>
      </div>
    </div>
  );
};
