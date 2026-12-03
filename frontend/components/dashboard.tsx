"use client";

import { useEffect, useMemo, useState } from "react";
import {
  ArrowUpRight, CalendarDays, Clock4, Compass, Gauge, LayoutGrid, Map, MapPin, Plane, RotateCcw, Route, TimerReset,
} from "lucide-react";
import { AIRLINE_NAMES, availableAirlines, count, formatPeriod, periodRange, rollup, selectRows } from "../lib/data";
import { useManifest, useTable } from "../lib/use-flight-data";
import { AirlinesView, AirportsView, CausesView, DepartureView, RoutesView } from "./flight-views";
import { Overview, OverviewSkeleton } from "./overview";
import { RouteExplorer } from "./route-explorer";
import type { RouteDirection } from "./route-explorer";
import { Feedback, Loading, MultiSelect } from "./ui";

const NAV = {
  overview: { name: "Overview", title: "Flight performance overview", description: "Arrival reliability across U.S. reporting carriers.", icon: LayoutGrid },
  departure: { name: "Departure Hours", title: "Departure hours", description: "See how arrival delays vary by scheduled takeoff time.", icon: Clock4 },
  airports: { name: "Airport Hotspots", title: "Airport hotspots", description: "Compare arrival performance by origin or destination airport.", icon: MapPin },
  routes: { name: "Route Hotspots", title: "Route hotspots", description: "Compare flight performance by nonstop direction.", icon: Route },
  explorer: { name: "Route Explorer", title: "Route explorer", description: "Explore historic flights between two airports in a selected direction.", icon: Map },
  causes: { name: "Delay Reasons", title: "Delay reasons", description: "Explore what carriers reported about delayed flights.", icon: TimerReset },
  airlines: { name: "Airline Reliability", title: "Airline reliability", description: "Compare completion, cancellation and arrival performance by carrier.", icon: Gauge },
} as const;

type Page = keyof typeof NAV;
const NAV_PAGES = Object.keys(NAV) as Page[];
const SOURCE = "https://www.transtats.bts.gov/TableInfo.asp?gnoyr_VQ=FGJ";

function useView() {
  const [view, setView] = useState<{ page: Page; direction?: RouteDirection }>({ page: "overview" });
  useEffect(() => {
    function sync() {
      const fragment = window.location.hash.slice(1);
      if (fragment === "dashboard-content") return;
      const [page, origin, destination] = fragment.split("/");
      const direction = page === "explorer" && /^[A-Z0-9]{3}$/.test(origin ?? "") && /^[A-Z0-9]{3}$/.test(destination ?? "")
        ? { origin, destination } : undefined;
      setView({ page: NAV_PAGES.includes(page as Page) ? page as Page : "overview", direction });
    }
    function onChange() {
      sync();
      if (window.location.hash !== "#dashboard-content") window.scrollTo(0, 0);
    }
    sync();
    window.addEventListener("hashchange", onChange);
    return () => window.removeEventListener("hashchange", onChange);
  }, []);
  return view;
}

function Sidebar({ page }: { page: Page }) {
  return (
    <aside className="sidebar">
      <a href="#overview" className="brand" aria-label="Flight Delay Analytics overview">
        <span className="brand-mark"><Plane size={22} strokeWidth={1.75} aria-hidden="true" /></span>
        <span>Flight Delay<span className="brand-subtitle">Analytics</span></span>
      </a>
      <nav className="navigation" aria-label="Dashboard sections">
        {NAV_PAGES.map(key => {
          const { name, icon: Icon } = NAV[key];
          return <a href={`#${key}`} aria-current={key === page ? "page" : undefined} key={key}>
            <Icon size={18} aria-hidden="true" /><span>{name}</span>
          </a>;
        })}
      </nav>
      <div className="sidebar-source">
        <span className="source-icon"><Compass size={20} aria-hidden="true" /></span>
        <div><span className="sidebar-source-label">Data source</span><a href={SOURCE} target="_blank" rel="noreferrer">BTS TranStats <ArrowUpRight size={13} aria-hidden="true" /></a></div>
      </div>
    </aside>
  );
}

function airlineLabel(code: string) {
  return AIRLINE_NAMES[code] ? `${code} · ${AIRLINE_NAMES[code]}` : code;
}

const releaseDate = new Intl.DateTimeFormat("en-US", { dateStyle: "medium", timeZone: "UTC" });

export function Dashboard() {
  const { page, direction } = useView();
  const manifestResponse = useManifest();
  const manifest = manifestResponse.state === "ready" ? manifestResponse.data : undefined;
  const airlineResponse = useTable(manifest, "airline_delay");
  const data = airlineResponse.state === "ready" ? airlineResponse.data : null;
  const [periods, setPeriods] = useState<string[]>([]);
  const [airlines, setAirlines] = useState<string[]>([]);
  const available = useMemo(() => manifest ? availableAirlines(manifest, periods) : [], [manifest, periods]);
  const scope = useMemo(() => ({ periods, airlines: airlines.filter(airline => available.includes(airline)) }), [periods, airlines, available]);
  const filtered = useMemo(() => data ? selectRows(data, scope) : [], [data, scope]);
  const totals = useMemo(() => rollup(filtered), [filtered]);
  const activeMonths = new Set(filtered.map(row => row.period)).size;
  const activeCarriers = new Set(filtered.map(row => row.airline)).size;
  const config = NAV[page];
  const loading = manifestResponse.state === "loading" || (manifest && airlineResponse.state === "loading");
  const plainError = manifestResponse.state === "error" ? manifestResponse : airlineResponse.state === "error" ? airlineResponse : null;

  return (
    <div className="shell">
      <a href="#dashboard-content" className="skip-link">Skip to content</a>
      <Sidebar page={page} />
      <main className="main" id="dashboard-content">
        <header className="page-header">
          <div className="page-heading">
            <div className="context-label"><span /> U.S. domestic flights</div>
            <h1>{config.title}</h1>
            <p>{config.description}</p>
          </div>
          {manifest && (
            <div className="coverage-card">
              <CalendarDays size={19} aria-hidden="true" />
              <div><span>Dataset coverage</span><strong>{periodRange(manifest.periods)}</strong><small>{manifest.periods.length} reporting {manifest.periods.length === 1 ? "month" : "months"}</small></div>
            </div>
          )}
        </header>

        {manifest && (
          <section className="scope-panel" aria-label="Reporting filters">
            <MultiSelect label="Reporting month" options={manifest.periods} values={scope.periods} display={formatPeriod} empty="All reporting months"
              onChange={selected => {
                setPeriods(selected);
                const nextAirlines = availableAirlines(manifest, selected);
                setAirlines(previous => previous.filter(airline => nextAirlines.includes(airline)));
              }} />
            <MultiSelect label="Airline" options={available} values={scope.airlines} display={airlineLabel} empty="All airlines" onChange={setAirlines} />
            <button className="reset-button" type="button" onClick={() => { setPeriods([]); setAirlines([]); }} disabled={!scope.periods.length && !scope.airlines.length}>
              <RotateCcw size={15} aria-hidden="true" /> Reset filters
            </button>
            {data && <div className="scope-summary" aria-live="polite">
              <strong>{count(totals.scheduled_flights)} scheduled flights</strong>
              <span>{activeMonths} {activeMonths === 1 ? "month" : "months"} · {activeCarriers} {activeCarriers === 1 ? "airline" : "airlines"}</span>
            </div>}
          </section>
        )}

        <div className="page-view" key={page}>
          {plainError && <Feedback heading="The flight data could not be loaded" detail={plainError.message} retry={plainError.retry} />}
          {!plainError && loading && (page === "overview" ? <OverviewSkeleton /> : <Loading>Loading the data release…</Loading>)}
          {!plainError && manifest && data && (filtered.length ? (
            page === "overview" ? <Overview manifest={manifest} scope={scope} totals={totals} /> :
            page === "departure" ? <DepartureView manifest={manifest} scope={scope} /> :
            page === "airports" ? <AirportsView manifest={manifest} scope={scope} /> :
            page === "routes" ? <RoutesView manifest={manifest} scope={scope} /> :
            page === "explorer" ? <RouteExplorer key={`${direction?.origin}|${direction?.destination}`} manifest={manifest} scope={scope} initial={direction} /> :
            page === "causes" ? <CausesView manifest={manifest} scope={scope} /> :
            <AirlinesView rows={filtered} />
          ) : <Feedback heading="No flights match the reporting filters" detail="Choose another reporting month or airline." />)}
        </div>

        <footer className="footer">
          <a href={SOURCE} target="_blank" rel="noreferrer">Bureau of Transportation Statistics · Reporting carrier data <ArrowUpRight size={13} aria-hidden="true" /></a>
          {manifest && <div className="release-details">
            <span>{manifest.origin} · Snapshot generated {releaseDate.format(new Date(manifest.producedAt))} (UTC)</span>
            <span className="release-id">Release <code>{manifest.releaseId}</code></span>
          </div>}
        </footer>
      </main>
    </div>
  );
}
