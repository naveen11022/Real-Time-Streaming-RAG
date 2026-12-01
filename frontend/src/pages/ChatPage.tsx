import React, { useEffect, useState } from "react";
import { Send } from "lucide-react";
import { StatusBadge } from "../components/StatusBadge";
import { apiClient } from "../services/api";
import type { Citation, DocumentItem, TemporalAnalysis, TokenUsage } from "../types/api";

interface ChatMessage {
  id: string;
  role: "user" | "assistant";
  content: string;
  temporal?: TemporalAnalysis;
  citations?: Citation[];
  model?: string;
  usage?: TokenUsage;
  latencyMs?: number;
  insufficient?: boolean;
}

export const ChatPage: React.FC = () => {
  const [docs, setDocs] = useState<DocumentItem[]>([]);
  const [selectedDoc, setSelectedDoc] = useState("");
  const [temporalMode, setTemporalMode] = useState("auto");
  const [asOfValid, setAsOfValid] = useState("");
  const [asOfSystem, setAsOfSystem] = useState("");
  const [input, setInput] = useState("");
  const [streaming, setStreaming] = useState(false);
  const [messages, setMessages] = useState<ChatMessage[]>([]);

  useEffect(() => {
    void apiClient.listDocuments(1, 50).then((res) => setDocs(res.items)).catch(() => {});
  }, []);

  const sendQuery = async (e: React.FormEvent) => {
    e.preventDefault();
    const q = input.trim();
    if (!q || streaming) return;

    const userMsg: ChatMessage = {
      id: `u-${Date.now()}`,
      role: "user",
      content: q,
    };
    const assistantId = `a-${Date.now()}`;
    const assistantMsg: ChatMessage = {
      id: assistantId,
      role: "assistant",
      content: "",
    };

    setMessages((prev) => [...prev, userMsg, assistantMsg]);
    setInput("");
    setStreaming(true);

    try {
      await apiClient.streamQuery(
        {
          query: q,
          document_id: selectedDoc || null,
          temporal_mode: temporalMode,
          as_of_valid: asOfValid ? new Date(asOfValid).toISOString() : null,
          as_of_system: asOfSystem ? new Date(asOfSystem).toISOString() : null,
        },
        {
          onMetadata: (meta) => {
            setMessages((prev) =>
              prev.map((m) =>
                m.id === assistantId
                  ? {
                      ...m,
                      temporal: meta.temporal_analysis,
                      citations: meta.citations,
                      insufficient: meta.insufficient_context,
                    }
                  : m
              )
            );
          },
          onToken: (delta) => {
            setMessages((prev) =>
              prev.map((m) =>
                m.id === assistantId ? { ...m, content: m.content + delta } : m
              )
            );
          },
          onDone: (done) => {
            setMessages((prev) =>
              prev.map((m) =>
                m.id === assistantId
                  ? {
                      ...m,
                      model: done.model,
                      usage: done.usage,
                      latencyMs: done.latency_ms,
                    }
                  : m
              )
            );
          },
        }
      );
    } catch (err) {
      const errText = err instanceof Error ? err.message : "Query failed";
      setMessages((prev) =>
        prev.map((m) =>
          m.id === assistantId ? { ...m, content: `Error: ${errText}` } : m
        )
      );
    } finally {
      setStreaming(false);
    }
  };

  return (
    <div className="space-y-4">
      <div>
        <h1 className="text-xl font-semibold text-slate-900">
          Temporally Grounded RAG Chat
        </h1>
        <p className="text-sm text-slate-500">
          Ask current, historical valid-time, system transaction-time, or policy change questions
        </p>
      </div>

      <div className="bg-white border border-slate-200 rounded-lg p-4 shadow-sm grid grid-cols-1 md:grid-cols-4 gap-3">
        <div>
          <label className="block text-xs font-medium text-slate-600 mb-1">
            Document Scope
          </label>
          <select
            value={selectedDoc}
            onChange={(e) => setSelectedDoc(e.target.value)}
            className="w-full px-3 py-1.5 text-sm border border-slate-300 rounded-md bg-white"
          >
            <option value="">All Active Documents</option>
            {docs.map((d) => (
              <option key={d.id} value={d.external_id}>
                {d.title} ({d.external_id})
              </option>
            ))}
          </select>
        </div>
        <div>
          <label className="block text-xs font-medium text-slate-600 mb-1">
            Temporal Mode
          </label>
          <select
            value={temporalMode}
            onChange={(e) => setTemporalMode(e.target.value)}
            className="w-full px-3 py-1.5 text-sm border border-slate-300 rounded-md bg-white"
          >
            <option value="auto">Auto-Detect Intent</option>
            <option value="current">Current Policy Only</option>
            <option value="historical">Historical Valid Time</option>
            <option value="system_knowledge">System Knowledge Time</option>
            <option value="history">Version History / Diff</option>
          </select>
        </div>
        <div>
          <label className="block text-xs font-medium text-slate-600 mb-1">
            As-Of Valid Time (optional)
          </label>
          <input
            type="datetime-local"
            value={asOfValid}
            onChange={(e) => setAsOfValid(e.target.value)}
            className="w-full px-3 py-1.5 text-sm border border-slate-300 rounded-md"
          />
        </div>
        <div>
          <label className="block text-xs font-medium text-slate-600 mb-1">
            As-Of System Time (optional)
          </label>
          <input
            type="datetime-local"
            value={asOfSystem}
            onChange={(e) => setAsOfSystem(e.target.value)}
            className="w-full px-3 py-1.5 text-sm border border-slate-300 rounded-md"
          />
        </div>
      </div>

      <div className="bg-white border border-slate-200 rounded-lg shadow-sm flex flex-col h-[540px]">
        <div className="flex-1 overflow-y-auto p-5 space-y-4">
          {messages.length === 0 ? (
            <div className="text-center text-sm text-slate-500 py-16">
              Ask a question such as &ldquo;What is the current policy?&rdquo; or
              &ldquo;What was the policy on 2026-01-15?&rdquo;
            </div>
          ) : (
            messages.map((m) => (
              <div
                key={m.id}
                className={`flex ${
                  m.role === "user" ? "justify-end" : "justify-start"
                }`}
              >
                <div
                  className={`max-w-3xl rounded-lg px-4 py-3 text-sm ${
                    m.role === "user"
                      ? "bg-sky-600 text-white"
                      : "bg-slate-50 border border-slate-200 text-slate-900"
                  }`}
                >
                  {m.temporal && (
                    <div className="mb-2 flex flex-wrap items-center gap-2 text-xs">
                      <StatusBadge value={m.temporal.intent} />
                      <span className="text-slate-500">
                        {m.temporal.explanation}
                      </span>
                    </div>
                  )}

                  <div className="whitespace-pre-wrap leading-relaxed">
                    {m.content || (streaming ? "Thinking..." : "")}
                  </div>

                  {m.citations && m.citations.length > 0 && (
                    <div className="mt-3 pt-3 border-t border-slate-200 space-y-1.5">
                      <div className="text-xs font-semibold text-slate-600">
                        Grounded Sources ({m.citations.length})
                      </div>
                      {m.citations.map((c, idx) => (
                        <div
                          key={`${c.deterministic_chunk_id}-${idx}`}
                          className="text-xs bg-white border border-slate-200 rounded p-2"
                        >
                          <div className="flex flex-wrap items-center justify-between gap-2 font-medium text-slate-800">
                            <span>
                              {c.title} ({c.external_id}) · v{c.version_number} · p.
                              {c.page_number}
                            </span>
                            <span className="flex items-center gap-2">
                              <StatusBadge value={c.version_status} />
                              <span className="text-slate-500">
                                score {c.score.toFixed(3)}
                              </span>
                            </span>
                          </div>
                          <div className="mt-1 text-slate-600">{c.excerpt}</div>
                        </div>
                      ))}
                    </div>
                  )}

                  {m.model && (
                    <div className="mt-2 text-[11px] text-slate-400">
                      Model: {m.model} · Tokens: {m.usage?.total_tokens ?? 0} ·{" "}
                      {m.latencyMs?.toFixed(0)} ms
                    </div>
                  )}
                </div>
              </div>
            ))
          )}
        </div>

        <form
          onSubmit={sendQuery}
          className="p-3 border-t border-slate-200 flex items-center gap-2"
        >
          <input
            type="text"
            value={input}
            onChange={(e) => setInput(e.target.value)}
            placeholder="Ask a current or historical question..."
            className="flex-1 px-3 py-2 text-sm border border-slate-300 rounded-md focus:outline-none focus:ring-2 focus:ring-sky-500"
          />
          <button
            type="submit"
            disabled={!input.trim() || streaming}
            className="inline-flex items-center gap-2 px-4 py-2 text-sm font-medium bg-sky-600 text-white rounded-md hover:bg-sky-700 disabled:opacity-50"
          >
            <Send className="w-4 h-4" />
            Send
          </button>
        </form>
      </div>
    </div>
  );
};
