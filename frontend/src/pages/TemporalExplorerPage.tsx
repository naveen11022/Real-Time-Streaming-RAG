import React, { useEffect, useState } from "react";
import { StatusBadge } from "../components/StatusBadge";
import { apiClient } from "../services/api";
import type {
  DocumentItem,
  TemporalCurrentResponse,
  TemporalTimelineResponse,
} from "../types/api";

export const TemporalExplorerPage: React.FC = () => {
  const [docs, setDocs] = useState<DocumentItem[]>([]);
  const [selectedDoc, setSelectedDoc] = useState("");
  const [timeline, setTimeline] = useState<TemporalTimelineResponse | null>(null);
  const [probeAt, setProbeAt] = useState("");
  const [probeResult, setProbeResult] = useState<TemporalCurrentResponse | null>(
    null
  );

  useEffect(() => {
    void apiClient.listDocuments(1, 50).then((res) => {
      setDocs(res.items);
      if (res.items.length > 0 && !selectedDoc) {
        setSelectedDoc(res.items[0].external_id);
      }
    });
  }, [selectedDoc]);

  useEffect(() => {
    if (!selectedDoc) return;
    void apiClient
      .getTemporalHistory(selectedDoc)
      .then((res) => setTimeline(res))
      .catch(() => setTimeline(null));
  }, [selectedDoc]);

  const runProbe = async () => {
    if (!selectedDoc) return;
    const atIso = probeAt ? new Date(probeAt).toISOString() : undefined;
    const res = await apiClient.getTemporalCurrent(selectedDoc, atIso);
    setProbeResult(res);
  };

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold text-slate-900">
          Bitemporal Knowledge Explorer
        </h1>
        <p className="text-sm text-slate-500">
          Inspect valid-time intervals, transaction-time ingestion timestamps, and version supersession
        </p>
      </div>

      <div className="bg-white border border-slate-200 rounded-lg p-4 shadow-sm flex flex-wrap items-end gap-4">
        <div className="min-w-[240px]">
          <label className="block text-xs font-medium text-slate-600 mb-1">
            Select Document
          </label>
          <select
            value={selectedDoc}
            onChange={(e) => setSelectedDoc(e.target.value)}
            className="w-full px-3 py-1.5 text-sm border border-slate-300 rounded-md bg-white"
          >
            {docs.map((d) => (
              <option key={d.id} value={d.external_id}>
                {d.title} ({d.external_id})
              </option>
            ))}
          </select>
        </div>

        <div>
          <label className="block text-xs font-medium text-slate-600 mb-1">
            Point-in-Time Lookup (Valid Time)
          </label>
          <input
            type="datetime-local"
            value={probeAt}
            onChange={(e) => setProbeAt(e.target.value)}
            className="px-3 py-1.5 text-sm border border-slate-300 rounded-md"
          />
        </div>

        <button
          onClick={() => void runProbe()}
          disabled={!selectedDoc}
          className="px-4 py-1.5 text-sm font-medium bg-sky-600 text-white rounded-md hover:bg-sky-700 disabled:opacity-50"
        >
          Evaluate Valid Version
        </button>
      </div>

      {probeResult && (
        <div className="bg-sky-50 border border-sky-200 rounded-lg p-4 text-sm">
          <div className="font-semibold text-sky-900">{probeResult.message}</div>
          {probeResult.selected_version && (
            <div className="mt-1 text-sky-800">
              Selected v{probeResult.selected_version.version_number} (
              {probeResult.selected_version.status}) · Preview:{" "}
              {probeResult.selected_version.summary_preview}
            </div>
          )}
        </div>
      )}

      {timeline && (
        <div className="grid grid-cols-1 lg:grid-cols-3 gap-6">
          <div className="lg:col-span-2 bg-white border border-slate-200 rounded-lg p-5 shadow-sm space-y-4">
            <h2 className="text-sm font-semibold text-slate-900">
              Version Timeline ({timeline.versions.length} versions)
            </h2>
            <div className="space-y-3">
              {timeline.versions.map((v) => (
                <div
                  key={v.version_id}
                  className={`border rounded-lg p-4 ${
                    v.is_currently_valid
                      ? "border-emerald-300 bg-emerald-50/40"
                      : "border-slate-200 bg-white"
                  }`}
                >
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="flex items-center gap-2">
                      <span className="font-semibold text-slate-900">
                        Version v{v.version_number}
                      </span>
                      <StatusBadge value={v.status} />
                      {v.is_outdated && (
                        <span className="text-xs px-2 py-0.5 rounded bg-amber-50 text-amber-700 border border-amber-200">
                          Outdated
                          {v.superseded_by_version_number
                            ? ` (superseded by v${v.superseded_by_version_number})`
                            : ""}
                        </span>
                      )}
                    </div>
                    <span className="text-xs text-slate-500">
                      {v.chunk_count} chunks
                    </span>
                  </div>

                  <div className="mt-2 grid grid-cols-1 sm:grid-cols-3 gap-2 text-xs text-slate-600">
                    <div>
                      <span className="font-medium">Valid From:</span>{" "}
                      {new Date(v.valid_from).toLocaleString()}
                    </div>
                    <div>
                      <span className="font-medium">Valid Until:</span>{" "}
                      {v.valid_until
                        ? new Date(v.valid_until).toLocaleString()
                        : "Open-ended"}
                    </div>
                    <div>
                      <span className="font-medium">Recorded At:</span>{" "}
                      {new Date(v.recorded_at).toLocaleString()}
                    </div>
                  </div>

                  {v.summary_preview && (
                    <div className="mt-2 text-xs text-slate-700 bg-slate-50 p-2 rounded border border-slate-100">
                      {v.summary_preview}...
                    </div>
                  )}
                </div>
              ))}
            </div>
          </div>

          <div className="bg-white border border-slate-200 rounded-lg p-5 shadow-sm space-y-3">
            <h2 className="text-sm font-semibold text-slate-900">
              Incremental Version Diffs
            </h2>
            {timeline.changes.length === 0 ? (
              <div className="text-sm text-slate-500">
                Upload a second version to inspect chunk-level diffs.
              </div>
            ) : (
              <div className="space-y-3">
                {timeline.changes.map((c) => (
                  <div
                    key={`${c.from_version}-${c.to_version}`}
                    className="border border-slate-200 rounded-md p-3 text-xs space-y-1"
                  >
                    <div className="font-semibold text-slate-900">
                      v{c.from_version} &rarr; v{c.to_version}
                    </div>
                    <div className="text-slate-500">
                      {new Date(c.changed_at).toLocaleString()}
                    </div>
                    <div className="flex items-center gap-3 pt-1">
                      <span className="text-emerald-700">
                        +{c.added_chunks} new/changed
                      </span>
                      <span className="text-rose-700">
                        -{c.removed_chunks} removed
                      </span>
                      <span className="text-sky-700">
                        {c.reused_chunks} reused
                      </span>
                    </div>
                  </div>
                ))}
              </div>
            )}
          </div>
        </div>
      )}
    </div>
  );
};
