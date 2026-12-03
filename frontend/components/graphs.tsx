"use client";

import dynamic from "next/dynamic";
import { count, formatMetric, metricValue } from "../lib/data";
import type { CauseSummary, FlightTotals, Metric } from "../lib/data";

const chartLoading = () => <div className="chart-placeholder" role="status">Loading chart…</div>;
export const HourChart = dynamic(() => import("./charts").then(module => module.HourChart), { ssr: false, loading: chartLoading });
export const MonthlyChart = dynamic(() => import("./charts").then(module => module.MonthlyChart), { ssr: false, loading: chartLoading });
export const AirportScatter = dynamic(() => import("./charts").then(module => module.AirportScatter), { ssr: false, loading: chartLoading });

export function CauseBars({ rows, measure }: { rows: readonly CauseSummary[]; measure: "share" | "minutes" }) {
  const max = Math.max(0, ...rows.map(row => row[measure] ?? 0));
  return (
    <ul className="cause-bars" aria-label={measure === "share" ? "Share of reported delay minutes" : "Reported delay minutes"}>
      {rows.map(row => {
        const value = row[measure];
        return (
          <li key={row.key}>
            <div className="bar-label">
              <span>{row.label}</span>
              <strong>{value === null ? "—" : measure === "share" ? `${value.toFixed(1)}%` : count(value)}</strong>
            </div>
            <div className="bar-track" aria-hidden="true">
              <span style={{ width: `${value && max ? value / max * 100 : 0}%`, backgroundColor: row.color }} />
            </div>
          </li>
        );
      })}
    </ul>
  );
}

export function RankBars({ rows, measure = "late_arrivals", tone = "teal" }: {
  rows: readonly { key: string; name: string; totals: FlightTotals }[];
  measure?: Metric | "late_arrivals" | "completed_flights";
  tone?: "teal" | "clay";
}) {
  function value(row: typeof rows[number]) {
    if (measure === "late_arrivals" || measure === "completed_flights") return row.totals[measure];
    return metricValue(row.totals, measure);
  }

  const max = Math.max(1, ...rows.map(row => Math.abs(value(row) ?? 0)));
  const signedAxis = measure === "signed" && rows.some(row => (value(row) ?? 0) < 0);
  return (
    <ol className={`rank-bars rank-${tone}`}>
      {rows.map((row, index) => {
        const number = value(row);
        const display = (measure === "late_arrivals" || measure === "completed_flights")
          ? count(number ?? 0)
          : formatMetric(number, measure);
        const signed = number ?? 0;
        const width = Math.abs(signed) / max * (signedAxis ? 50 : 100);
        const start = signedAxis ? (signed < 0 ? 50 - width : 50) : 0;
        return (
          <li key={row.key}>
            <span className="rank-index">{index + 1}</span>
            <div className="rank-measure">
              <div className="bar-label"><span>{row.name}</span><strong>{display}</strong></div>
              <div className={`bar-track${signedAxis ? " signed-axis" : ""}`} aria-hidden="true">
                <span style={{ width: `${width}%`, marginLeft: `${start}%` }} />
              </div>
            </div>
          </li>
        );
      })}
    </ol>
  );
}
