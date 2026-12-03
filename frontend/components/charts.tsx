"use client";

import {
  Area, AreaChart, CartesianGrid, Line, LineChart, ResponsiveContainer, Scatter, ScatterChart, Tooltip, XAxis, YAxis,
} from "recharts";
import { count, formatHour, formatMetric, formatPeriod, shortCount } from "../lib/data";
import type { Metric } from "../lib/data";

export type HourPoint = { hour: number; value: number | null; scheduled: number; completed: number };
export type AirportPoint = { code: string; value: number; completed: number };

function chartTick(value: number, metric: Metric) {
  return metric === "signed" ? `${value}m` : `${value}%`;
}

export function HourChart({ data, metric }: { data: readonly HourPoint[]; metric: Metric }) {
  return (
    <figure className="chart-wrap" aria-label="Delay by scheduled local departure hour">
      <ResponsiveContainer width="100%" height={253} minWidth={160} debounce={40}>
        <AreaChart data={data} margin={{ top: 14, right: 12, bottom: 5, left: -16 }} accessibilityLayer>
          <defs>
            <linearGradient id="hour-area-fill" x1="0" x2="0" y1="0" y2="1">
              <stop offset="0%" stopColor="#9fc5b9" stopOpacity={0.72} />
              <stop offset="100%" stopColor="#e9f2ed" stopOpacity={0.4} />
            </linearGradient>
          </defs>
          <CartesianGrid vertical={false} stroke="#e7ebe4" />
          <XAxis type="number" dataKey="hour" domain={[0, 23]} ticks={[0, 4, 8, 12, 16, 20, 23]}
            tickLine={false} axisLine={false} tickMargin={12} tick={{ fontSize: 11, fill: "#556561" }}
            tickFormatter={value => formatHour(Number(value))} minTickGap={18} />
          <YAxis tickLine={false} axisLine={false} tickMargin={7} tick={{ fontSize: 11, fill: "#556561" }}
            tickFormatter={value => chartTick(Number(value), metric)} width={56} tickCount={5} />
          <Tooltip cursor={{ stroke: "#7ea29a", strokeDasharray: "3 4" }} content={({ active, payload }) => {
            const point = payload?.[0]?.payload as HourPoint | undefined;
            if (!active || !point || point.value === null) return null;
            return (
              <div className="chart-tooltip">
                <strong>{formatHour(point.hour)} · {formatMetric(point.value, metric)}</strong>
                <span>{count(point.completed)} completed flights</span>
                <span>{count(point.scheduled)} scheduled flights</span>
              </div>
            );
          }} />
          <Area type="linear" dataKey="value" stroke="#286b65" strokeWidth={2.6} fill="url(#hour-area-fill)"
            activeDot={{ r: 5, stroke: "#fff", strokeWidth: 2, fill: "#286b65" }} isAnimationActive={false} />
        </AreaChart>
      </ResponsiveContainer>
    </figure>
  );
}

export function AirportScatter({ data }: { data: AirportPoint[] }) {
  return (
    <figure className="chart-wrap" aria-label="Completed flight volume and late arrival rate by airport">
      <ResponsiveContainer width="100%" height={306} minWidth={160} debounce={40}>
        <ScatterChart margin={{ top: 15, bottom: 6, left: -15, right: 12 }} accessibilityLayer>
          <CartesianGrid stroke="#e7ebe4" />
          <XAxis type="number" dataKey="completed" name="Completed" scale="log" domain={[1, "auto"]}
            tickLine={false} axisLine={false} tickMargin={11} tick={{ fontSize: 11, fill: "#556561" }}
            tickFormatter={value => shortCount(Number(value))} />
          <YAxis type="number" dataKey="value" name="Late arrivals"
            tickLine={false} axisLine={false} tickMargin={7} tick={{ fontSize: 11, fill: "#556561" }}
            tickFormatter={value => `${value}%`} />
          <Tooltip content={({ active, payload }) => {
            const point = payload?.[0]?.payload as AirportPoint | undefined;
            if (!active || !point) return null;
            return <div className="chart-tooltip"><strong>{point.code} · {point.value.toFixed(2)}% late</strong><span>{count(point.completed)} completed flights</span></div>;
          }} />
          <Scatter data={data} fill="#286b65" fillOpacity={0.62} isAnimationActive={false} />
        </ScatterChart>
      </ResponsiveContainer>
      <figcaption className="chart-caption">Completed flights (log scale) · Late arrivals (%)</figcaption>
    </figure>
  );
}

export type MonthlyMeasure = "scheduled" | "late" | "signed";
export type MonthlyPoint = { period: string; value: number | null; scheduled: number; completed: number };

const monthTick = new Intl.DateTimeFormat("en-US", { month: "short", year: "2-digit", timeZone: "UTC" });

export function MonthlyChart({ data, measure }: { data: readonly MonthlyPoint[]; measure: MonthlyMeasure }) {
  const formatTick = (value: number) => measure === "scheduled" ? shortCount(value) : chartTick(value, measure);
  return (
    <figure className="chart-wrap" aria-label="Monthly performance of the selected directional route">
      <ResponsiveContainer width="100%" height={250} minWidth={160} debounce={40}>
        <LineChart data={data} margin={{ top: 15, right: 15, bottom: 6, left: -9 }} accessibilityLayer>
          <CartesianGrid vertical={false} stroke="#e7ebe4" />
          <XAxis dataKey="period" tickLine={false} axisLine={false} tickMargin={10}
            tick={{ fontSize: 11, fill: "#556561" }} minTickGap={18}
            tickFormatter={value => monthTick.format(new Date(`${value}-01T00:00:00Z`))} />
          <YAxis tickLine={false} axisLine={false} tickMargin={7} tick={{ fontSize: 11, fill: "#556561" }}
            tickFormatter={formatTick} width={60} tickCount={5} />
          <Tooltip content={({ active, payload }) => {
            const point = payload?.[0]?.payload as MonthlyPoint | undefined;
            if (!active || !point || point.value === null) return null;
            const value = measure === "scheduled" ? `${count(point.value)} scheduled flights` : formatMetric(point.value, measure);
            return (
              <div className="chart-tooltip">
                <strong>{formatPeriod(point.period)} · {value}</strong>
                <span>{count(point.completed)} completed flights</span>
              </div>
            );
          }} />
          <Line dataKey="value" stroke="#286b65" strokeWidth={2.6} dot={{ r: 3 }} activeDot={{ r: 5 }}
            isAnimationActive={false} connectNulls={false} />
        </LineChart>
      </ResponsiveContainer>
    </figure>
  );
}
