"use client";

import { useMemo } from "react";
import { BellRing, CircleMinus, Clock3, Gauge } from "lucide-react";
import { formatHour, formatMetric, count, metricValue, periodRange, selectRows, sumCauses } from "../lib/data";
import type { FlightTotals, Manifest, Scope } from "../lib/data";
import { hourExtrema, hourPoints, hotspots, summarizeAirports, summarizeHours, summarizeRoutes } from "../lib/analysis";
import { useTable } from "../lib/use-flight-data";
import { CauseBars, HourChart, RankBars } from "./graphs";
import { Explore, Feedback, Loading, Panel, useNearViewport } from "./ui";

export function KPIGrid({ totals }: { totals: FlightTotals }) {
  const metrics = [
    { metric: "late", name: "Late arrivals", icon: Clock3, note: `${count(totals.late_arrivals)} flights arrived ≥15 min late` },
    { metric: "severe", name: "Severe delays", icon: BellRing, note: `${count(totals.severe_arrivals)} flights arrived ≥60 min late` },
    { metric: "cancelled", name: "Cancellations", icon: CircleMinus, note: `${count(totals.cancelled_flights)} scheduled flights cancelled` },
    { metric: "signed", name: "Avg. arrival delay", icon: Gauge, note: "Early arrivals reduce this average" },
  ] as const;
  return (
    <section className="kpi-grid" aria-label="Network performance metrics">
      {metrics.map(({ metric, name, icon: Icon, note }) => (
        <article className={`kpi-card kpi-${metric}`} key={metric}>
          <div className="kpi-label"><span className="kpi-icon"><Icon size={17} aria-hidden="true" /></span><h2>{name}</h2></div>
          <strong className="kpi-value">{formatMetric(metricValue(totals, metric), metric)}</strong>
          <p>{note}</p>
        </article>
      ))}
    </section>
  );
}

function HoursPreview({ manifest, scope }: { manifest: Manifest; scope: Scope }) {
  const response = useTable(manifest, "departure_hour");
  const hours = useMemo(() => response.state === "ready"
    ? summarizeHours(selectRows(response.data, scope)) : [], [response.state, response.state === "ready" ? response.data : null, scope]);
  const extremes = hourExtrema(hours, "late", 100);
  return (
    <Panel title="Delay by departure hour" description="Late arrivals by scheduled local departure"
      action={<Explore page="departure">By hour</Explore>}>
      {response.state === "loading" && <Loading>Loading hourly delays…</Loading>}
      {response.state === "error" && <Feedback heading="Hourly delays unavailable" detail={response.message} retry={response.retry} />}
      {response.state === "ready" && (hours.length ? <>
        <HourChart data={hourPoints(hours, "late")} metric="late" />
        {extremes && <p className="chart-caption">Peak among hours with at least 100 completed flights: <strong>{formatHour(extremes.worst.hour)} local · {formatMetric(extremes.worst.value, "late")}</strong></p>}
      </> : <Feedback heading="No hourly results" detail="Try another month or carrier." />)}
    </Panel>
  );
}

function CausesPreview({ manifest, scope }: { manifest: Manifest; scope: Scope }) {
  const response = useTable(manifest, "delay_reason");
  const rows = response.state === "ready" ? sumCauses(selectRows(response.data, scope)) : [];
  return (
    <Panel title="What caused delays?" description="Share of reported delay minutes"
      action={<Explore page="causes">All causes</Explore>}>
      {response.state === "loading" && <Loading>Loading reported causes…</Loading>}
      {response.state === "error" && <Feedback heading="Delay causes unavailable" detail={response.message} retry={response.retry} />}
      {response.state === "ready" && (rows.some(row => row.share !== null)
        ? <CauseBars rows={rows} measure="share" />
        : <Feedback heading="No reported cause minutes" />)}
    </Panel>
  );
}

function HotspotPreviews({ manifest, scope }: { manifest: Manifest; scope: Scope }) {
  const near = useNearViewport();
  const airports = useTable(manifest, "airport_hotspots", near.visible);
  const routes = useTable(manifest, "route_hotspots", near.visible);
  const airportRows = useMemo(() => airports.state === "ready"
    ? hotspots(summarizeAirports(selectRows(airports.data, scope), "destination"), 100)
      .slice(0, 5).map(row => ({ ...row, name: row.detail.code })) : [],
  [airports.state, airports.state === "ready" ? airports.data : null, scope]);
  const routeRows = useMemo(() => routes.state === "ready"
    ? hotspots(summarizeRoutes(selectRows(routes.data, scope)), 50)
      .slice(0, 5).map(row => ({ ...row, name: row.detail.label })) : [],
  [routes.state, routes.state === "ready" ? routes.data : null, scope]);
  return (
    <div ref={near.container} className="chart-grid">
      <Panel title="Arrival airport hotspots" description="Late arrivals at destinations with 100+ completed flights"
        action={<Explore page="airports">Airports</Explore>}>
        {airports.state === "loading" && <Loading>Loading airport rankings…</Loading>}
        {airports.state === "error" && <Feedback heading="Airport rankings unavailable" detail={airports.message} retry={airports.retry} />}
        {airports.state === "ready" && (airportRows.length ? <RankBars rows={airportRows} /> : <Feedback heading="No airport meets the volume threshold" />)}
      </Panel>
      <Panel title="Route hotspots" description="Late arrivals on nonstop routes with 50+ completed flights"
        action={<Explore page="routes">Routes</Explore>}>
        {routes.state === "loading" && <Loading>Loading route rankings…</Loading>}
        {routes.state === "error" && <Feedback heading="Route rankings unavailable" detail={routes.message} retry={routes.retry} />}
        {routes.state === "ready" && (routeRows.length ? <RankBars rows={routeRows} tone="clay" /> : <Feedback heading="No route meets the volume threshold" />)}
      </Panel>
    </div>
  );
}

function ProcessingRun({ manifest }: { manifest: Manifest }) {
  const run = manifest.execution;
  if (!run) return null;
  const seconds = Math.round(run.pipelineSeconds);
  const duration = seconds < 60 ? `${seconds} sec` : `${Math.floor(seconds / 60)} min ${seconds % 60} sec`;
  const size = run.rawBytes >= 1e9 ? `${(run.rawBytes / 1e9).toFixed(2)} GB` : `${(run.rawBytes / 1e6).toFixed(1)} MB`;
  return (
    <Panel title="Snapshot processing" description={run.latestBatch ? "Latest AWS batch and total reporting coverage" : "Execution details for the complete published snapshot"}>
      <dl className="execution-grid">
        <div><dt>Compute</dt><dd>{run.instanceType} · {run.region}</dd></div>
        <div><dt>Runtime</dt><dd>Spark {run.sparkVersion} · Delta {run.deltaVersion}</dd></div>
        <div><dt>{run.latestBatch ? "Latest batch time" : "Pipeline time"}</dt><dd>{duration}</dd></div>
        <div><dt>Total dataset</dt><dd>{size} · {count(run.scheduledFlights)} scheduled</dd></div>
        {run.latestBatch && <div><dt>Latest batch</dt><dd>{count(run.latestBatch.records)} records · {periodRange(run.latestBatch.periods)}</dd></div>}
      </dl>
    </Panel>
  );
}

export function Overview({ manifest, scope, totals }: { manifest: Manifest; scope: Scope; totals: FlightTotals }) {
  return (
    <div className="view-stack">
      <KPIGrid totals={totals} />
      <div className="chart-grid main-charts">
        <HoursPreview manifest={manifest} scope={scope} />
        <CausesPreview manifest={manifest} scope={scope} />
      </div>
      <HotspotPreviews manifest={manifest} scope={scope} />
      <ProcessingRun manifest={manifest} />
    </div>
  );
}

export function OverviewSkeleton() {
  return (
    <section className="kpi-grid" aria-label="Loading flight metrics">
      {Array.from({ length: 4 }, (_, index) => (
        <div key={index} className="kpi-card skeleton-card"><span /><strong /><p /></div>
      ))}
    </section>
  );
}
