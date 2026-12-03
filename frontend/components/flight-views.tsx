"use client";

import { useDeferredValue, useMemo, useState } from "react";
import { Search } from "lucide-react";
import {
  AIRLINE_NAMES, CAUSES, count, formatHour, formatMetric, METRICS, metricValue, selectRows, sumCauses,
} from "../lib/data";
import type { CauseSummary, Flight, FlightTotals, Manifest, Metric, Scope } from "../lib/data";
import {
  airportCities, causesByAirline, hourExtrema, hourPoints, hotspots, matchesRoute, parseRouteSearch,
  summarizeAirlines, summarizeAirports, summarizeHours, summarizeRoutes,
} from "../lib/analysis";
import type { AirlineGroup, AirportGroup, HourGroup, RouteGroup } from "../lib/analysis";
import { useTable } from "../lib/use-flight-data";
import { AirportScatter, CauseBars, HourChart, RankBars } from "./graphs";
import { KPIGrid } from "./overview";
import { countColumn, DataTable, Explore, Feedback, Loading, metricColumn, NumberField, Panel, scopeOptions, Segmented, Select } from "./ui";
import type { Column } from "./ui";

type ViewProps = { manifest: Manifest; scope: Scope };

const MIN_AIRPORT = 100;
const MIN_ROUTE = 50;
const HOUR_METRICS = ["late", "severe", "cancelled", "signed"] as const;
const AIRLINE_METRICS = ["late", "severe", "cancelled", "signed", "lateDuration", "completed_flights"] as const;
type AirlineMetric = typeof AIRLINE_METRICS[number];

function BaseColumns<T extends { totals: FlightTotals }>(): Column<T>[] {
  return [
    countColumn("scheduled_flights", "Scheduled"),
    countColumn("completed_flights", "Completed"),
    countColumn("late_arrivals", "Late flights"),
    metricColumn("late"), metricColumn("severe"), metricColumn("cancelled"), metricColumn("signed"),
  ];
}

const HOUR_COLUMNS: Column<HourGroup>[] = [
  { id: "time", label: "Local hour", value: row => row.detail, show: row => formatHour(row.detail) },
  ...BaseColumns<HourGroup>(),
];
const AIRPORT_COLUMNS: Column<AirportGroup>[] = [
  { id: "airport", label: "Airport", value: row => row.detail.code, show: row => <strong>{row.detail.code}</strong> },
  { id: "city", label: "City", value: row => row.detail.city },
  ...BaseColumns<AirportGroup>(),
];
const ROUTE_COLUMNS: Column<RouteGroup>[] = [
  { id: "route", label: "Direction", value: row => row.detail.label, show: row => <strong>{row.detail.label}</strong> },
  ...BaseColumns<RouteGroup>(),
];
function airlineName(code: string) { return AIRLINE_NAMES[code] ?? code; }

const AIRLINE_COLUMNS: Column<AirlineGroup>[] = [
  { id: "name", label: "Airline", value: row => airlineName(row.detail), show: row => <div className="cell-airline"><strong>{row.detail}</strong><span>{AIRLINE_NAMES[row.detail]}</span></div> },
  ...BaseColumns<AirlineGroup>(), metricColumn("lateDuration"),
];

export function DepartureView({ manifest, scope }: ViewProps) {
  const response = useTable(manifest, "departure_hour");
  const [metric, setMetric] = useState<Metric>("late");
  const [minimum, setMinimum] = useState(100);
  const rows = response.state === "ready" ? summarizeHours(selectRows(response.data, scope)) : [];
  const points = hourPoints(rows, metric);
  const extrema = hourExtrema(rows, metric, minimum);
  const denominator = metric === "cancelled" ? "scheduled" : "completed";
  const unknown = rows.find(row => row.detail < 0)?.totals.scheduled_flights ?? 0;

  if (response.state === "loading") return <Loading>Loading departure hours…</Loading>;
  if (response.state === "error") return <Feedback heading="Departure hours unavailable" detail={response.message} retry={response.retry} />;

  return (
    <div className="view-stack">
      <Panel title="Hourly performance" description="Departures grouped by scheduled local time at the origin airport">
        <div className="view-controls">
          <Select label="Metric" value={metric} options={HOUR_METRICS.map(option => ({ value: option, label: METRICS[option].label }))} onChange={setMetric} />
          <NumberField label={`Minimum ${denominator} flights for highlights`} value={minimum} change={setMinimum} />
        </div>
        {points.some(point => point.value !== null)
          ? <HourChart data={points} metric={metric} />
          : <Feedback heading="No results for this metric" detail="Choose another metric or change the reporting scope." />}
        {extrema ? (
          <div className="summary-grid">
            <div><span>Lowest observed</span><strong>{formatHour(extrema.best.hour)} · {formatMetric(extrema.best.value, metric)}</strong><small>{count(extrema.best.flights)} {denominator} flights</small></div>
            <div><span>Highest observed</span><strong>{formatHour(extrema.worst.hour)} · {formatMetric(extrema.worst.value, metric)}</strong><small>{count(extrema.worst.flights)} {denominator} flights</small></div>
          </div>
        ) : <p className="chart-caption">Highlights require two qualifying hours with different values.</p>}
        {unknown > 0 && <p className="chart-caption">{count(unknown)} scheduled flights have unknown departure times and appear only in the table.</p>}
      </Panel>
      <Panel title="Departure hour breakdown">
        <DataTable rows={rows} columns={HOUR_COLUMNS} rowKey={row => row.key} label="Departure hour breakdown" pageSize={24} />
      </Panel>
    </div>
  );
}

export function AirportsView({ manifest, scope }: ViewProps) {
  const response = useTable(manifest, "airport_hotspots");
  const [role, setRole] = useState<"destination" | "origin">("destination");
  const [airport, setAirport] = useState("");
  const [minimum, setMinimum] = useState(MIN_AIRPORT);
  const source = response.state === "ready" ? response.data : null;
  const rows = useMemo(() => source ? summarizeAirports(selectRows(source, scope), role) : [], [source, scope, role]);
  const codes = rows.map(row => row.detail.code).sort();
  const selected = codes.includes(airport) ? airport : "";
  const ranked = hotspots(rows.filter(row => !selected || row.detail.code === selected), minimum);
  const points = ranked.flatMap(row => {
    const value = metricValue(row.totals, "late");
    return value === null ? [] : [{ code: row.detail.code, value, completed: row.totals.completed_flights }];
  });

  if (response.state === "loading") return <Loading>Loading airports…</Loading>;
  if (response.state === "error") return <Feedback heading="Airport data unavailable" detail={response.message} retry={response.retry} />;

  return (
    <div className="view-stack">
      <div className="view-controls standalone-controls">
        <Segmented label="Airport role" value={role} options={[{ value: "destination", label: "Destination" }, { value: "origin", label: "Origin" }]} onChange={setRole} />
        <Select label="Airport" value={selected} options={scopeOptions(codes, "All airports")} onChange={setAirport} />
        <NumberField label="Minimum completed flights" value={minimum} change={setMinimum} />
      </div>
      <div className="chart-grid">
        <Panel title="Airports ranked by late arrivals" description={role === "origin"
          ? "Flights departing these airports that subsequently arrived late"
          : "Flights arriving late at these airports"}>
          {ranked.length ? <RankBars rows={ranked.slice(0, 8).map(row => ({ ...row, name: row.detail.code }))} />
            : <Feedback heading="No airport meets these filters" detail="Lower the minimum or widen the reporting scope." />}
        </Panel>
        <Panel title="Flight volume and delay rate" description="Qualified airports in the reporting scope">
          {points.length ? <AirportScatter data={points} /> : <Feedback heading="No volume data in this selection" />}
        </Panel>
      </div>
      <Panel title="Airport comparison">
        <DataTable key={`${role}|${selected}|${minimum}`} rows={ranked} columns={AIRPORT_COLUMNS} rowKey={row => row.key}
          label="Airport comparison" defaultSort={{ id: "late_arrivals", descending: true }} />
      </Panel>
    </div>
  );
}


export function RoutesView({ manifest, scope }: ViewProps) {
  const response = useTable(manifest, "route_hotspots");
  const [origin, setOrigin] = useState("");
  const [destination, setDestination] = useState("");
  const [minimum, setMinimum] = useState(MIN_ROUTE);
  const [search, setSearch] = useState("");
  const deferredSearch = useDeferredValue(search);
  const query = useMemo(() => parseRouteSearch(deferredSearch), [deferredSearch]);
  const cityResponse = useTable(manifest, "airport_hotspots", query.needsCities);
  const cityData = cityResponse.state === "ready" ? cityResponse.data : null;
  const cities = useMemo(() => airportCities(cityData ? selectRows(cityData, scope) : []), [cityData, scope]);
  const source = response.state === "ready" ? response.data : null;
  const routes = useMemo(() => source ? summarizeRoutes(selectRows(source, scope)) : [], [source, scope]);
  const origins = useMemo(() => [...new Set(routes.map(row => row.detail.origin))].sort(), [routes]);
  const destinations = useMemo(() => [...new Set(routes.map(row => row.detail.destination))].sort(), [routes]);
  const activeOrigin = origins.includes(origin) ? origin : "";
  const activeDestination = destinations.includes(destination) ? destination : "";
  const matching = useMemo(() => routes.filter(row =>
    (!activeOrigin || row.detail.origin === activeOrigin) && (!activeDestination || row.detail.destination === activeDestination),
  ), [routes, activeOrigin, activeDestination]);
  const visibleRows = useMemo(() => query.first || query.second
    ? matching.filter(row => matchesRoute(row.detail, query, cities)) : matching, [matching, query, cities]);
  const ranked = useMemo(() => hotspots(matching, minimum), [matching, minimum]);
  const selected = activeOrigin && activeDestination ? matching[0] : undefined;

  if (response.state === "loading") return <Loading>Loading nonstop routes…</Loading>;
  if (response.state === "error") return <Feedback heading="Route data unavailable" detail={response.message} retry={response.retry} />;

  return (
    <div className="view-stack">
      <div className="view-controls standalone-controls">
        <Select label="Origin airport" value={activeOrigin} options={scopeOptions(origins, "All origins")} onChange={setOrigin} />
        <Select label="Destination airport" value={activeDestination} options={scopeOptions(destinations, "All destinations")} onChange={setDestination} />
        <NumberField label="Minimum completed flights for ranking" value={minimum} change={setMinimum} />
      </div>
      {selected && (
        <Panel title={selected.detail.label} description={`${count(selected.totals.scheduled_flights)} scheduled · ${count(selected.totals.completed_flights)} completed flights`}
          action={<Explore page={`explorer/${selected.detail.origin}/${selected.detail.destination}`}>Explore this route</Explore>}>
          <KPIGrid totals={selected.totals} />
        </Panel>
      )}
      <Panel title="Routes ranked by late arrivals" description={`Nonstop directions with at least ${count(minimum)} completed flights`}>
        {ranked.length ? <RankBars rows={ranked.slice(0, 8).map(row => ({ ...row, name: row.detail.label }))} tone="clay" />
          : <Feedback heading="No route meets these filters" detail="Lower the minimum or choose different airports." />}
      </Panel>
      <Panel title="Compare routes" description="Includes routes at every flight volume">
        <label className="field table-search">
          <span className="field-label">Search routes</span>
          <span className="search-wrap"><Search size={16} aria-hidden="true" />
            <input className="control" type="search" placeholder="Airport, city or direction"
              value={search} onChange={event => setSearch(event.target.value)} />
          </span>
        </label>
        {query.needsCities && cityResponse.state === "loading" ? <Loading>Looking up airport cities…</Loading> :
          query.needsCities && cityResponse.state === "error" ? (
            <Feedback heading="City search unavailable" detail={cityResponse.message} retry={cityResponse.retry} />
          ) : (
            <DataTable key={`${activeOrigin}|${activeDestination}|${query.first}|${query.second}|${scope.periods.join(",")}|${scope.airlines.join(",")}`}
              rows={visibleRows} columns={ROUTE_COLUMNS} rowKey={row => row.key} label="Route comparison"
              defaultSort={{ id: "late_arrivals", descending: true }} />
          )}
      </Panel>
    </div>
  );
}

type CauseDetail = CauseSummary & { airline?: string };
const CAUSE_COLUMNS: Column<CauseDetail>[] = [
  { id: "cause", label: "Reported cause", value: row => row.label },
  { id: "minutes", label: "Delay minutes", align: "right", value: row => row.minutes, show: row => row.minutes === null ? "—" : count(row.minutes) },
  { id: "share", label: "Share", align: "right", value: row => row.share, show: row => row.share === null ? "—" : `${row.share.toFixed(2)}%` },
];
const CARRIER_CAUSE_COLUMNS: Column<CauseDetail>[] = [
  { id: "airline", label: "Airline", value: row => row.airline ?? "" }, ...CAUSE_COLUMNS,
];

function CarrierCauses({ rows, measure }: { rows: ReturnType<typeof causesByAirline>; measure: "share" | "minutes" }) {
  const totals = rows.map(group => group.causes.reduce((sum, cause) => sum + (cause[measure] ?? 0), 0));
  const max = measure === "share" ? 100 : Math.max(1, ...totals);
  return (
    <>
      <ul className="cause-legend" aria-label="Cause legend">
        {CAUSES.map(cause => <li key={cause.key}><i style={{ backgroundColor: cause.color }} aria-hidden="true" />{cause.label}</li>)}
      </ul>
      <ul className="carrier-causes">
        {rows.map((group, index) => {
          const known = group.causes.some(cause => cause[measure] !== null);
          return (
            <li key={group.airline}>
              <strong>{group.airline}</strong>
              <div className="stacked-bar">
                {CAUSES.map(definition => {
                  const value = group.causes.find(cause => cause.key === definition.key)?.[measure];
                  const display = value === null || value === undefined ? "No reported data"
                    : measure === "share" ? `${value.toFixed(2)}%` : `${count(value)} min`;
                  return <span key={definition.key} role="img" aria-label={`${definition.label} · ${display}`}
                    title={`${definition.label} · ${display}`}
                    style={{ width: `${(value ?? 0) / max * 100}%`, backgroundColor: definition.color }} />;
                })}
              </div>
              <span>{!known ? "—" : measure === "share" ? `${totals[index].toFixed(0)}%` : count(totals[index])}</span>
            </li>
          );
        })}
      </ul>
    </>
  );
}

export function CausesView({ manifest, scope }: ViewProps) {
  const response = useTable(manifest, "delay_reason");
  const [breakdown, setBreakdown] = useState<"overall" | "carrier">("overall");
  const [measure, setMeasure] = useState<"share" | "minutes">("share");
  const selected = response.state === "ready" ? selectRows(response.data, scope) : [];
  const overview = sumCauses(selected);
  const airlines = breakdown === "carrier" ? causesByAirline(selected) : [];
  const rows: readonly CauseDetail[] = breakdown === "carrier"
    ? airlines.flatMap(group => group.causes.map(row => ({ ...row, airline: group.airline }))) : overview;

  if (response.state === "loading") return <Loading>Loading delay causes…</Loading>;
  if (response.state === "error") return <Feedback heading="Delay cause data unavailable" detail={response.message} retry={response.retry} />;

  return (
    <div className="view-stack">
      <Panel title="Reported delay minutes" description={breakdown === "overall"
        ? "Operational causes recorded by reporting carriers"
        : "Each carrier’s shares use its own reported cause minutes"}>
        <div className="view-controls">
          <Segmented label="Breakdown" value={breakdown} options={[{ value: "overall", label: "Overall" }, { value: "carrier", label: "By airline" }]} onChange={setBreakdown} />
          <Segmented label="Measure" value={measure} options={[{ value: "share", label: "Percent share" }, { value: "minutes", label: "Total minutes" }]} onChange={setMeasure} />
        </div>
        {rows.some(row => row[measure] !== null)
          ? breakdown === "overall" ? <CauseBars rows={overview} measure={measure} /> : <CarrierCauses rows={airlines} measure={measure} />
          : <Feedback heading="No reported cause minutes" detail="Carriers report delay minutes only for qualifying flights." />}
        <p className="chart-caption">Shares compare reported minutes. Weather can also contribute to aircraft arriving late on later flights.</p>
      </Panel>
      <Panel title="Delay cause breakdown">
        <DataTable key={breakdown} rows={rows}
          columns={breakdown === "overall" ? CAUSE_COLUMNS : CARRIER_CAUSE_COLUMNS}
          rowKey={row => `${row.airline ?? "overall"}|${row.key}`} label="Delay cause breakdown" pageSize={15} />
      </Panel>
    </div>
  );
}

export function AirlinesView({ rows }: { rows: readonly Flight[] }) {
  const [metric, setMetric] = useState<AirlineMetric>("late");
  const [direction, setDirection] = useState<"low" | "high">("low");
  const airlines = summarizeAirlines(rows);
  const value = (row: AirlineGroup) => metric === "completed_flights" ? row.totals.completed_flights : metricValue(row.totals, metric);
  const ranked = [...airlines].sort((left, right) => {
    const a = value(left);
    const b = value(right);
    if (a === null) return b === null ? left.key.localeCompare(right.key) : 1;
    if (b === null) return -1;
    return (direction === "low" ? a - b : b - a) || left.key.localeCompare(right.key);
  });

  return (
    <div className="view-stack">
      <Panel title="Airline comparison" description="Results are unadjusted for each carrier’s routes and schedules">
        <div className="view-controls">
          <Select label="Rank by" value={metric} options={AIRLINE_METRICS.map(option => ({
            value: option, label: option === "completed_flights" ? "Completed flights" : METRICS[option].label,
          }))} onChange={setMetric} />
          <Segmented label="Sort order" value={direction} options={[{ value: "low", label: "Lowest first" }, { value: "high", label: "Highest first" }]} onChange={setDirection} />
        </div>
        {ranked.some(row => value(row) !== null)
          ? <RankBars rows={ranked.filter(row => value(row) !== null).map(row => ({ ...row, name: `${row.detail} · ${airlineName(row.detail)}` }))} measure={metric} />
          : <Feedback heading="No results for this metric" />}
      </Panel>
      <Panel title="Carrier operating results">
        <DataTable rows={ranked} columns={AIRLINE_COLUMNS} rowKey={row => row.key} label="Carrier operating results" />
      </Panel>
    </div>
  );
}
