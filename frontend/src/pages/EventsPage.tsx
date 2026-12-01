import React, { useCallback, useState } from "react";
import { StatusBadge } from "../components/StatusBadge";
import { usePolling } from "../hooks/usePolling";
import { apiClient } from "../services/api";

export const EventsPage: React.FC = () => {
  const [statusFilter, setStatusFilter] = useState("");
  const [autoRefresh, setAutoRefresh] = useState(true);

  const fetchEvents = useCallback(
    () =>
      apiClient.listEvents({
        page: 1,
        pageSize: 50,
        status: statusFilter || undefined,
      }),
    [statusFilter]
  );

  const events = usePolling(fetchEvents, 3000, autoRefresh);

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-4">
        <div>
          <h1 className="text-xl font-semibold text-slate-900">
            Live Kafka Event Monitor
          </h1>
          <p className="text-sm text-slate-500">
            Real-time stream of document ingestion events, retries, and DLQ states
          </p>
        </div>

        <div className="flex items-center gap-3">
          <select
            value={statusFilter}
            onChange={(e) => setStatusFilter(e.target.value)}
            className="px-3 py-1.5 text-sm bg-white border border-slate-300 rounded-md"
          >
            <option value="">All Statuses</option>
            <option value="COMPLETED">COMPLETED</option>
            <option value="PROCESSING">PROCESSING</option>
            <option value="FAILED">FAILED</option>
            <option value="DLQ">DLQ</option>
            <option value="DUPLICATE_SKIPPED">DUPLICATE_SKIPPED</option>
          </select>

          <label className="inline-flex items-center gap-2 text-sm text-slate-700">
            <input
              type="checkbox"
              checked={autoRefresh}
              onChange={(e) => setAutoRefresh(e.target.checked)}
              className="rounded border-slate-300"
            />
            Auto-poll (3s)
          </label>
        </div>
      </div>

      <div className="bg-white border border-slate-200 rounded-lg shadow-sm overflow-x-auto">
        <table className="w-full text-sm">
          <thead className="bg-slate-50 border-b border-slate-200 text-xs uppercase text-slate-500">
            <tr>
              <th className="py-3 px-4 text-left">Event Type</th>
              <th className="py-3 px-4 text-left">Event ID</th>
              <th className="py-3 px-4 text-left">Document UUID</th>
              <th className="py-3 px-4 text-left">Version</th>
              <th className="py-3 px-4 text-left">Status</th>
              <th className="py-3 px-4 text-left">Retries</th>
              <th className="py-3 px-4 text-left">Received</th>
              <th className="py-3 px-4 text-left">Failure Detail</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-slate-100">
            {(events.data?.items ?? []).length === 0 ? (
              <tr>
                <td colSpan={8} className="py-6 text-center text-slate-500">
                  No matching Kafka events found.
                </td>
              </tr>
            ) : (
              events.data?.items.map((ev) => (
                <tr key={ev.id} className="hover:bg-slate-50">
                  <td className="py-2.5 px-4 font-medium text-slate-900">
                    {ev.event_type}
                  </td>
                  <td className="py-2.5 px-4 font-mono text-xs text-slate-600">
                    {ev.event_id.slice(0, 12)}...
                  </td>
                  <td className="py-2.5 px-4 font-mono text-xs text-slate-600">
                    {ev.document_id ? `${ev.document_id.slice(0, 8)}...` : "—"}
                  </td>
                  <td className="py-2.5 px-4">
                    {ev.version_number ? `v${ev.version_number}` : "—"}
                  </td>
                  <td className="py-2.5 px-4">
                    <StatusBadge value={ev.status} />
                  </td>
                  <td className="py-2.5 px-4 tabular-nums">{ev.retry_count}</td>
                  <td className="py-2.5 px-4 text-xs text-slate-500">
                    {new Date(ev.received_at).toLocaleString()}
                  </td>
                  <td className="py-2.5 px-4 text-xs text-rose-600 max-w-xs truncate">
                    {ev.error_message || "—"}
                  </td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>
    </div>
  );
};
