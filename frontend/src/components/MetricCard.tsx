import React from "react";

interface MetricCardProps {
  label: string;
  value: string | number;
  sublabel?: string;
  accent?: "default" | "success" | "warning" | "danger";
}

const ACCENT_MAP: Record<NonNullable<MetricCardProps["accent"]>, string> = {
  default: "border-slate-200",
  success: "border-l-4 border-l-emerald-500 border-slate-200",
  warning: "border-l-4 border-l-amber-500 border-slate-200",
  danger: "border-l-4 border-l-rose-500 border-slate-200",
};

export const MetricCard: React.FC<MetricCardProps> = ({
  label,
  value,
  sublabel,
  accent = "default",
}) => {
  return (
    <div className={`bg-white border rounded-lg p-4 shadow-sm ${ACCENT_MAP[accent]}`}>
      <div className="text-xs font-medium uppercase tracking-wider text-slate-500">
        {label}
      </div>
      <div className="mt-1.5 text-2xl font-semibold text-slate-900 tabular-nums">
        {value}
      </div>
      {sublabel && <div className="mt-1 text-xs text-slate-500">{sublabel}</div>}
    </div>
  );
};
