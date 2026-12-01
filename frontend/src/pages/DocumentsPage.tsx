import React, { useCallback, useState } from "react";
import { RotateCw, Trash2, Upload } from "lucide-react";
import { StatusBadge } from "../components/StatusBadge";
import { usePolling } from "../hooks/usePolling";
import { apiClient } from "../services/api";
import type { DocumentItem, DocumentVersion, ProcessingJob } from "../types/api";

export const DocumentsPage: React.FC = () => {
  const fetchDocs = useCallback(() => apiClient.listDocuments(1, 50), []);
  const docs = usePolling(fetchDocs, 4000);

  const [file, setFile] = useState<File | null>(null);
  const [docIdInput, setDocIdInput] = useState("");
  const [titleInput, setTitleInput] = useState("");
  const [validFrom, setValidFrom] = useState("");
  const [validUntil, setValidUntil] = useState("");
  const [uploading, setUploading] = useState(false);
  const [uploadMsg, setUploadMsg] = useState<string | null>(null);
  const [activeJob, setActiveJob] = useState<ProcessingJob | null>(null);

  const [selectedDoc, setSelectedDoc] = useState<DocumentItem | null>(null);
  const [versions, setVersions] = useState<DocumentVersion[]>([]);

  const handleUpload = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!file) return;
    setUploading(true);
    setUploadMsg(null);
    try {
      const fd = new FormData();
      fd.append("file", file);
      if (docIdInput.trim()) fd.append("document_id", docIdInput.trim());
      if (titleInput.trim()) fd.append("title", titleInput.trim());
      if (validFrom) fd.append("valid_from", new Date(validFrom).toISOString());
      if (validUntil) fd.append("valid_until", new Date(validUntil).toISOString());

      const res = await apiClient.uploadDocument(fd);
      setUploadMsg(
        `Accepted ${res.external_id} v${res.version} (Job ${res.job_id.slice(0, 8)}...)`
      );
      setFile(null);
      void docs.refresh();

      // Poll job status briefly until completed or failed
      const pollJob = async (attempts = 0) => {
        if (attempts > 25) return;
        const job = await apiClient.getJob(res.job_id);
        setActiveJob(job);
        if (job.status === "QUEUED" || job.status === "PROCESSING") {
          window.setTimeout(() => void pollJob(attempts + 1), 1000);
        } else {
          void docs.refresh();
        }
      };
      void pollJob();
    } catch (err) {
      setUploadMsg(err instanceof Error ? err.message : "Upload failed");
    } finally {
      setUploading(false);
    }
  };

  const inspectVersions = async (doc: DocumentItem) => {
    setSelectedDoc(doc);
    const list = await apiClient.getDocumentVersions(doc.external_id);
    setVersions(list);
  };

  const handleReprocess = async (externalId: string) => {
    await apiClient.reprocessDocument(externalId);
    void docs.refresh();
  };

  const handleDelete = async (externalId: string) => {
    await apiClient.deleteDocument(externalId);
    if (selectedDoc?.external_id === externalId) {
      setSelectedDoc(null);
      setVersions([]);
    }
    void docs.refresh();
  };

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold text-slate-900">
          Document Management
        </h1>
        <p className="text-sm text-slate-500">
          Upload new PDFs or publish new versions of existing documents with bitemporal validity
        </p>
      </div>

      <form
        onSubmit={handleUpload}
        className="bg-white border border-slate-200 rounded-lg p-5 shadow-sm space-y-4"
      >
        <div className="text-sm font-semibold text-slate-900">
          Upload / Update PDF Document
        </div>
        <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-5 gap-3">
          <div>
            <label className="block text-xs font-medium text-slate-600 mb-1">
              PDF File *
            </label>
            <input
              type="file"
              accept="application/pdf,.pdf"
              onChange={(e) => setFile(e.target.files?.[0] ?? null)}
              className="block w-full text-xs text-slate-700 file:mr-2 file:py-1.5 file:px-3 file:rounded file:border-0 file:bg-slate-100 file:text-slate-700 hover:file:bg-slate-200"
              required
            />
          </div>
          <div>
            <label className="block text-xs font-medium text-slate-600 mb-1">
              Document ID (reuse to version)
            </label>
            <input
              type="text"
              value={docIdInput}
              onChange={(e) => setDocIdInput(e.target.value)}
              placeholder="e.g. travel-policy"
              className="w-full px-3 py-1.5 text-sm border border-slate-300 rounded-md"
            />
          </div>
          <div>
            <label className="block text-xs font-medium text-slate-600 mb-1">
              Title
            </label>
            <input
              type="text"
              value={titleInput}
              onChange={(e) => setTitleInput(e.target.value)}
              placeholder="Corporate Travel Policy"
              className="w-full px-3 py-1.5 text-sm border border-slate-300 rounded-md"
            />
          </div>
          <div>
            <label className="block text-xs font-medium text-slate-600 mb-1">
              Valid From (optional)
            </label>
            <input
              type="datetime-local"
              value={validFrom}
              onChange={(e) => setValidFrom(e.target.value)}
              className="w-full px-3 py-1.5 text-sm border border-slate-300 rounded-md"
            />
          </div>
          <div>
            <label className="block text-xs font-medium text-slate-600 mb-1">
              Valid Until (optional)
            </label>
            <input
              type="datetime-local"
              value={validUntil}
              onChange={(e) => setValidUntil(e.target.value)}
              className="w-full px-3 py-1.5 text-sm border border-slate-300 rounded-md"
            />
          </div>
        </div>

        <div className="flex flex-wrap items-center gap-4">
          <button
            type="submit"
            disabled={!file || uploading}
            className="inline-flex items-center gap-2 px-4 py-2 text-sm font-medium bg-sky-600 text-white rounded-md hover:bg-sky-700 disabled:opacity-50"
          >
            <Upload className="w-4 h-4" />
            {uploading ? "Uploading..." : "Ingest PDF"}
          </button>
          {uploadMsg && (
            <span className="text-sm text-slate-700">{uploadMsg}</span>
          )}
          {activeJob && (
            <span className="inline-flex items-center gap-2 text-xs text-slate-600">
              Job Status: <StatusBadge value={activeJob.status} />
              {activeJob.total_chunks > 0 && (
                <span>
                  ({activeJob.embedded_chunks} embedded / {activeJob.reused_chunks} reused)
                </span>
              )}
            </span>
          )}
        </div>
      </form>

      <div className="bg-white border border-slate-200 rounded-lg shadow-sm overflow-hidden">
        <table className="w-full text-sm">
          <thead className="bg-slate-50 border-b border-slate-200 text-xs uppercase text-slate-500">
            <tr>
              <th className="py-3 px-4 text-left">Document</th>
              <th className="py-3 px-4 text-left">External ID</th>
              <th className="py-3 px-4 text-left">Active / Latest</th>
              <th className="py-3 px-4 text-left">Updated</th>
              <th className="py-3 px-4 text-right">Actions</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-slate-100">
            {(docs.data?.items ?? []).length === 0 ? (
              <tr>
                <td colSpan={5} className="py-6 text-center text-slate-500">
                  No documents ingested yet.
                </td>
              </tr>
            ) : (
              docs.data?.items.map((doc) => (
                <tr key={doc.id} className="hover:bg-slate-50">
                  <td className="py-3 px-4">
                    <div className="font-medium text-slate-900">{doc.title}</div>
                    <div className="text-xs text-slate-500">{doc.filename}</div>
                  </td>
                  <td className="py-3 px-4 font-mono text-xs text-slate-700">
                    {doc.external_id}
                  </td>
                  <td className="py-3 px-4">
                    <span className="font-medium">
                      {doc.active_version ? `v${doc.active_version}` : "None"}
                    </span>{" "}
                    <span className="text-slate-400">/ v{doc.latest_version}</span>
                  </td>
                  <td className="py-3 px-4 text-xs text-slate-500">
                    {new Date(doc.updated_at).toLocaleString()}
                  </td>
                  <td className="py-3 px-4 text-right space-x-2">
                    <button
                      onClick={() => void inspectVersions(doc)}
                      className="px-2.5 py-1 text-xs font-medium bg-slate-100 hover:bg-slate-200 text-slate-700 rounded"
                    >
                      Versions
                    </button>
                    <button
                      onClick={() => void handleReprocess(doc.external_id)}
                      title="Reprocess latest version"
                      className="inline-flex items-center gap-1 px-2.5 py-1 text-xs font-medium bg-sky-50 hover:bg-sky-100 text-sky-700 rounded"
                    >
                      <RotateCw className="w-3 h-3" />
                      Reprocess
                    </button>
                    <button
                      onClick={() => void handleDelete(doc.external_id)}
                      title="Delete document"
                      className="inline-flex items-center gap-1 px-2.5 py-1 text-xs font-medium bg-rose-50 hover:bg-rose-100 text-rose-700 rounded"
                    >
                      <Trash2 className="w-3 h-3" />
                      Delete
                    </button>
                  </td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>

      {selectedDoc && (
        <div className="bg-white border border-slate-200 rounded-lg p-5 shadow-sm space-y-3">
          <div className="flex items-center justify-between">
            <h2 className="text-sm font-semibold text-slate-900">
              Versions for {selectedDoc.title} ({selectedDoc.external_id})
            </h2>
            <button
              onClick={() => setSelectedDoc(null)}
              className="text-xs text-slate-500 hover:text-slate-800"
            >
              Close
            </button>
          </div>
          <div className="overflow-x-auto">
            <table className="w-full text-sm">
              <thead>
                <tr className="text-left text-xs uppercase text-slate-500 border-b border-slate-200">
                  <th className="pb-2 pr-3">Version</th>
                  <th className="pb-2 pr-3">Status</th>
                  <th className="pb-2 pr-3">Valid From</th>
                  <th className="pb-2 pr-3">Valid Until</th>
                  <th className="pb-2 pr-3">Recorded At</th>
                  <th className="pb-2">Chunks (Active/Total)</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100">
                {versions.map((v) => (
                  <tr key={v.id}>
                    <td className="py-2 pr-3 font-medium">v{v.version_number}</td>
                    <td className="py-2 pr-3">
                      <StatusBadge value={v.status} />
                    </td>
                    <td className="py-2 pr-3 text-xs text-slate-600">
                      {new Date(v.valid_from).toLocaleString()}
                    </td>
                    <td className="py-2 pr-3 text-xs text-slate-600">
                      {v.valid_until
                        ? new Date(v.valid_until).toLocaleString()
                        : "Open-ended"}
                    </td>
                    <td className="py-2 pr-3 text-xs text-slate-600">
                      {new Date(v.recorded_at).toLocaleString()}
                    </td>
                    <td className="py-2 text-xs text-slate-700">
                      {v.active_chunk_count} / {v.chunk_count}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}
    </div>
  );
};
