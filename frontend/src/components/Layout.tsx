import React from "react";
import {
  Activity,
  BarChart3,
  Clock,
  FileText,
  LayoutDashboard,
  MessageSquare,
} from "lucide-react";

export type NavKey =
  | "overview"
  | "documents"
  | "events"
  | "chat"
  | "temporal"
  | "analytics";

interface LayoutProps {
  activePage: NavKey;
  onSelect: (key: NavKey) => void;
  kbStatus?: string;
  children: React.ReactNode;
}

const NAV_ITEMS: { key: NavKey; label: string; icon: React.ComponentType<{ className?: string }> }[] = [
  { key: "overview", label: "Overview", icon: LayoutDashboard },
  { key: "documents", label: "Documents", icon: FileText },
  { key: "events", label: "Live Events", icon: Activity },
  { key: "chat", label: "RAG Chat", icon: MessageSquare },
  { key: "temporal", label: "Temporal Explorer", icon: Clock },
  { key: "analytics", label: "Analytics", icon: BarChart3 },
];

export const Layout: React.FC<LayoutProps> = ({
  activePage,
  onSelect,
  kbStatus,
  children,
}) => {
  return (
    <div className="min-h-screen flex bg-slate-50 text-slate-900">
      <aside className="w-60 bg-slate-900 text-slate-100 flex flex-col shrink-0">
        <div className="px-5 py-4 border-b border-slate-800">
          <div className="text-sm font-semibold tracking-wide text-white">
            STREAMING RAG
          </div>
          <div className="text-xs text-slate-400 mt-0.5">
            Event-Driven Bitemporal AI
          </div>
        </div>

        <nav className="flex-1 p-3 space-y-1">
          {NAV_ITEMS.map(({ key, label, icon: Icon }) => {
            const active = activePage === key;
            return (
              <button
                key={key}
                onClick={() => onSelect(key)}
                className={`w-full flex items-center gap-3 px-3 py-2 rounded-md text-sm font-medium text-left transition-colors ${
                  active
                    ? "bg-sky-600 text-white"
                    : "text-slate-300 hover:bg-slate-800 hover:text-white"
                }`}
              >
                <Icon className="w-4 h-4 shrink-0" />
                <span>{label}</span>
              </button>
            );
          })}
        </nav>

        <div className="p-4 border-t border-slate-800 text-xs text-slate-400">
          <div className="flex items-center justify-between">
            <span>KB Status</span>
            <span className="font-semibold text-slate-200">
              {kbStatus || "CHECKING"}
            </span>
          </div>
        </div>
      </aside>

      <main className="flex-1 min-w-0 overflow-y-auto">
        <div className="max-w-7xl mx-auto p-6">{children}</div>
      </main>
    </div>
  );
};
