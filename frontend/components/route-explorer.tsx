"use client";

import { useMemo, useState } from "react";
import { ArrowRight, ArrowRightLeft } from "lucide-react";
import { hourPoints, summarizeAirlines, summarizeHours } from "../lib/analysis";
import type { AirlineGroup, HourGroup } from "../lib/analysis";
import {
  AIRLINE_NAMES, count, formatHour, formatMetric, formatPeriod, groupFlights, metricValue, rollup, selectRows, sumCauses,
} from "../lib/data";
import type { FlightTotals, Manifest, Route, RouteShard, Scope } from "../lib/data";
import { useRouteDetails, useTable } from "../lib/use-flight-data";
import type { MonthlyMeasure } from "./charts";
import { CauseBars, HourChart, MonthlyChart } from "./graphs";
import { KPIGrid } from "./overview";
import { countColumn, DataTable, Feedback, Loading, metricColumn, NumberField, Panel, Segmented, Select } from "./ui";
import type { Column } from "./ui";

export type RouteDirection = { origin: string; destination: string };
type FlightGroup = { key: string; totals: FlightTotals };

const AIRLINE_COLUMNS: Column<AirlineGroup>[] = [
  {
    id: "airline", label: "Airline", value: row => row.key,
    show: row => <div className="cell-airline"><strong>{row.key}</strong><span>{AIRLINE_NAMES[row.key]}</span></div>,
  },
  countColumn("scheduled_flights", "Scheduled"), countColumn("completed_flights", "Completed"),
  metricColumn("late"), metricColumn("severe"), metricColumn("signed"), metricColumn("cancelled"),
];

const HOUR_COLUMNS: Column<HourGroup>[] = [
  { id: "hour", label: "Local departure", value: row => row.detail, show: row => formatHour(row.detail) },
  countColumn("scheduled_flights", "Scheduled"), countColumn("completed_flights", "Completed"),
  metricColumn("late"), metricColumn("signed"),
];

const MONTH_COLUMNS: Column<FlightGroup>[] = [
  { id: "month", label: "Reporting month", value: row => row.key, show: row => formatPeriod(row.key) },
  countColumn("scheduled_flights", "Scheduled"), countColumn("completed_flights", "Completed"),
  metricColumn("late"), metricColumn("signed"),
];

function RouteTrends({ flights, periods }: { flights: readonly Route[]; periods: readonly string[] }) {
  const [measure, setMeasure] = useState<MonthlyMeasure>("scheduled");
  const grouped = groupFlights(flights, row => ({ key: row.period, detail: row.period }))
    .sort((a, b) => a.key.localeCompare(b.key));
  const totals = new Map(grouped.map(row => [row.key, row.totals]));
  const points = periods.map(period => {
    const month = totals.get(period);
    return {
      period,
      value: !month ? null : measure === "scheduled" ? month.scheduled_flights : metricValue(month, measure),
      scheduled: month?.scheduled_flights ?? 0,
      completed: month?.completed_flights ?? 0,
    };
  });
  return (
    <Panel title="Monthly route trends" description="Flight volume and punctuality within the selected reporting months">
      <div className="view-controls">
        <Segmented label="Chart metric" value={measure} onChange={setMeasure} options={[
          { value: "scheduled", label: "Scheduled flights" },
          { value: "late", label: "Late arrival rate" },
          { value: "signed", label: "Avg. arrival delay" },
        ]} />
      </div>
      {points.some(point => point.value !== null)
        ? <MonthlyChart data={points} measure={measure} />
        : <Feedback heading="No monthly results for this metric" />}
      <DataTable rows={grouped} columns={MONTH_COLUMNS} rowKey={row => row.key} label="Monthly route trends" />
    </Panel>
  );
}

function HistoricalHours({ data }: { data: RouteShard["hours"] }) {
  const [minimum, setMinimum] = useState(50);
  const rows = summarizeHours(data);
  const points = hourPoints(rows, "late");
  const eligible = rows.flatMap(row => {
    const rate = metricValue(row.totals, "late");
    const sample = row.totals.completed_flights;
    return row.detail >= 0 && sample >= minimum && rate !== null
      ? [{ hour: row.detail, rate, sample }] : [];
  }).sort((a, b) => a.rate - b.rate || b.sample - a.sample || a.hour - b.hour);
  const unknown = rows.find(row => row.detail < 0)?.totals.scheduled_flights ?? 0;
  return (
    <Panel title="Delay by local departure hour" description="Historical late arrival rates by scheduled time at the origin airport">
      <div className="view-controls">
        <NumberField label="Minimum completed flights for highlights" value={minimum} change={setMinimum} />
      </div>
      {points.some(point => point.value !== null)
        ? <HourChart data={points} metric="late" />
        : <Feedback heading="No known departure hours with completed flights" />}
      {eligible.length > 1 ? (
        <div className="route-hour-highlights">
          <h3>Lowest historical late arrival rates</h3>
          <ul>{eligible.slice(0, 3).map(point => (
            <li key={point.hour}><strong>{formatHour(point.hour)} local · {formatMetric(point.rate, "late")}</strong><span>{count(point.sample)} completed</span></li>
          ))}</ul>
        </div>
      ) : <p className="chart-caption">At least two hours must meet the completed-flight threshold to compare departure windows.</p>}
      <p className="chart-caption route-history-note">Historical performance cannot predict or guarantee an individual flight’s arrival time.</p>
      {unknown > 0 && <p className="chart-caption">{count(unknown)} flights with unknown departure times appear only in the table.</p>}
      <DataTable rows={rows} columns={HOUR_COLUMNS} rowKey={row => row.key} label="Route departure hour breakdown" pageSize={24} />
    </Panel>
  );
}

function RouteCauses({ data }: { data: RouteShard["causes"] }) {
  const [measure, setMeasure] = useState<"share" | "minutes">("share");
  const causes = sumCauses(data);
  const reported = data.reduce((acc, row) => acc + row.reportedFlights, 0);
  return (
    <Panel title="Reported route delay causes" description={`${count(reported)} flights had at least one reported cause`}>
      <div className="view-controls">
        <Segmented label="Measure" value={measure} onChange={setMeasure} options={[
          { value: "share", label: "Percent share" }, { value: "minutes", label: "Total minutes" },
        ]} />
      </div>
      {causes.some(cause => cause[measure] !== null) ? <CauseBars rows={causes} measure={measure} />
        : <Feedback heading="No reported cause minutes in this selection" />}
      <p className="chart-caption">Shares use reported minutes. Missing causes remain unreported.</p>
    </Panel>
  );
}

function DirectionDetail({ manifest, direction, scope }: {
  manifest: Manifest; direction: RouteDirection; scope: Scope;
}) {
  const response = useRouteDetails(manifest, direction.origin);
  const selected = useMemo(() => {
    if (response.state !== "ready") return null;
    const { hours, causes } = response.data;
    return {
      hours: selectRows(hours, scope).filter(row => row.destination === direction.destination),
      causes: selectRows(causes, scope).filter(row => row.destination === direction.destination),
    };
  }, [response.state, response.state === "ready" ? response.data : null, direction.destination, scope]);
  if (!manifest.routeExplorer?.origins[direction.origin]) {
    return <Feedback heading="Detailed route data is unavailable in this release" detail="The route KPIs, carrier results and monthly trends are available above." />;
  }
  if (response.state === "loading") return <Loading>Loading historical departure hours and reported causes…</Loading>;
  if (response.state === "error") return <Feedback heading="Route detail could not be loaded" detail={response.message} retry={response.retry} />;
  if (!selected || !selected.hours.length || !selected.causes.length) {
    return <Feedback heading="No Route Explorer detail matches this selection" detail="Try another route, month or airline." />;
  }
  return (
    <div className="view-stack">
      <HistoricalHours data={selected.hours} />
      <RouteCauses data={selected.causes} />
    </div>
  );
}

export function RouteExplorer({ manifest, scope, initial }: { manifest: Manifest; scope: Scope; initial?: RouteDirection }) {
  const response = useTable(manifest, "route_hotspots");
  const airportResponse = useTable(manifest, "airport_hotspots");
  const [origin, setOrigin] = useState(initial?.origin ?? "");
  const [destination, setDestination] = useState(initial?.destination ?? "");
  const base = response.state === "ready" ? response.data : null;
  const airports = airportResponse.state === "ready" ? airportResponse.data : null;
  const scoped = useMemo(() => base ? selectRows(base, scope) : [], [base, scope]);
  const cityNames = useMemo(() => {
    const names = new Map<string, string>();
    for (const row of airports ?? []) if (row.city) names.set(row.code, row.city);
    return names;
  }, [airports]);
  const origins = useMemo(() => [...new Set(scoped.map(row => row.origin))].sort(), [scoped]);
  const destinations = useMemo(() => [...new Set(scoped.filter(row => row.origin === origin).map(row => row.destination))].sort(), [scoped, origin]);
  const flights = useMemo(() => scoped.filter(row => row.origin === origin && row.destination === destination), [scoped, origin, destination]);
  const canReverse = useMemo(() => scoped.some(row => row.origin === destination && row.destination === origin), [scoped, origin, destination]);
  const name = (code: string) => cityNames.get(code) ? `${code} · ${cityNames.get(code)}` : code;
  const options = (codes: readonly string[], label: string, current: string) => [
    { value: "", label }, ...codes.map(code => ({ value: code, label: name(code) })),
    ...(current && !codes.includes(current) ? [{ value: current, label: `${name(current)} · no matching flights` }] : []),
  ];

  if (response.state === "loading") return <Loading>Loading available route directions…</Loading>;
  if (response.state === "error") return <Feedback heading="Routes could not be loaded" detail={response.message} retry={response.retry} />;
  const totals = rollup(flights);
  const carriers = summarizeAirlines(flights);
  const periods = scope.periods.length ? scope.periods : manifest.periods;

  return (
    <div className="view-stack">
      <div className="view-controls standalone-controls route-explorer-controls">
        <Select label="Origin airport" value={origin} options={options(origins, "Select an origin", origin)}
          onChange={code => { setOrigin(code); setDestination(""); }} />
        <Select label="Destination airport" value={destination}
          options={options(destinations, origin ? "Select a destination" : "Choose an origin first", destination)}
          onChange={setDestination} />
        <button type="button" className="secondary-button" disabled={!canReverse} onClick={() => { setOrigin(destination); setDestination(origin); }}>
          <ArrowRightLeft size={15} aria-hidden="true" /> Reverse route
        </button>
      </div>

      {!flights.length ? (
        <Feedback heading={origin && destination ? "No flights match this directional route" : "Select a route to explore"}
          detail={origin && destination ? "Try a different reporting month, airline or airport." : "Choose an origin and destination, then use the reporting filters to set the months and airlines."} />
      ) : (
        <>
          <Panel title={`${origin} → ${destination}`}
            description={`${count(totals.scheduled_flights)} scheduled · ${count(totals.completed_flights)} completed flights`}>
            {(cityNames.get(origin) || cityNames.get(destination)) && (
              <p className="route-cities"><span>{cityNames.get(origin) ?? origin}</span><ArrowRight size={15} aria-hidden="true" /><span>{cityNames.get(destination) ?? destination}</span></p>
            )}
            <KPIGrid totals={totals} />
          </Panel>
          <Panel title="Airlines on this route" description="Scheduled and completed volumes show the sample size for each carrier">
            <DataTable rows={carriers} columns={AIRLINE_COLUMNS} rowKey={row => row.key} label="Airlines on the selected route"
              defaultSort={{ id: "scheduled_flights", descending: true }} />
          </Panel>
          <RouteTrends flights={flights} periods={periods} />
          <DirectionDetail key={`${origin}|${destination}`} manifest={manifest} direction={{ origin, destination }} scope={scope} />
        </>
      )}
    </div>
  );
}
