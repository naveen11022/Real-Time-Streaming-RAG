import React from "react";

const STATUS_STYLES: Record<string, string> = {
  ACTIVE: "bg-emerald-50 text-emerald-700 border-emerald-200",
  COMPLETED: "bg-emerald-50 text-emerald-700 border-emerald-200",
  READY: "bg-emerald-50 text-emerald-700 border-emerald-200",
  ok: "bg-emerald-50 text-emerald-700 border-emerald-200",
  PROCESSING: "bg-sky-50 text-sky-700 border-sky-200",
  QUEUED: "bg-amber-50 text-amber-700 border-amber-200",
  PENDING: "bg-amber-50 text-amber-700 border-amber-200",
  IDLE: "bg-slate-100 text-slate-700 border-slate-200",
  SUPERSEDED: "bg-indigo-50 text-indigo-700 border-indigo-200",
  FAILED: "bg-rose-50 text-rose-700 border-rose-200",
  DLQ: "bg-red-100 text-red-800 border-red-300",
  DEGRADED: "bg-rose-50 text-rose-700 border-rose-200",
  DELETED: "bg-slate-100 text-slate-500 border-slate-200",
  DUPLICATE_SKIPPED: "bg-slate-100 text-slate-600 border-slate-200",
};

export const StatusBadge: React.FC<{ value: string }> = ({ value }) => {
  const cls =
    STATUS_STYLES[value] ?? "bg-slate-100 text-slate-700 border-slate-200";
  return (
    <span
      className={`inline-flex items-center px-2 py-0.5 text-xs font-medium rounded border ${cls}`}
    >
      {value}
    </span>
  );
};
