import { emptyTotals, groupFlights, metricValue, METRICS, sumCauses } from "./data";
import type { Airport, CauseRow, Flight, FlightTotals, Hour, Metric, Route } from "./data";

export function summarizeHours(rows: readonly Hour[]) {
  return groupFlights(rows, row => ({ key: String(row.hour), detail: row.hour }))
    .sort((left, right) => left.detail - right.detail);
}

export type HourGroup = ReturnType<typeof summarizeHours>[number];

export function hourPoints(groups: readonly HourGroup[], metric: Metric) {
  const hours = new Map(groups.map(group => [group.detail, group.totals]));
  return Array.from({ length: 24 }, (_, hour) => {
    const totals = hours.get(hour) ?? emptyTotals();
    return {
      hour, value: metricValue(totals, metric),
      scheduled: totals.scheduled_flights, completed: totals.completed_flights,
    };
  });
}

export function hourExtrema(groups: readonly HourGroup[], metric: Metric, minimum: number) {
  const denominator = METRICS[metric].denominator;
  const eligible = groups.flatMap(group => {
    const value = metricValue(group.totals, metric);
    return group.detail >= 0 && group.totals[denominator] >= minimum && value !== null
      ? [{ hour: group.detail, value, flights: group.totals[denominator] }] : [];
  }).sort((left, right) => right.value - left.value);
  const best = eligible.at(-1);
  const worst = eligible[0];
  return best && worst && best.value !== worst.value ? { best, worst } : null;
}

export function summarizeAirports(rows: readonly Airport[], role: Airport["role"]) {
  const matching = rows.filter(row => row.role === role);
  const cities = new Map(matching.filter(row => row.city).map(row => [row.code, row.city]));
  return groupFlights(matching, row => ({ key: row.code, detail: { code: row.code, city: cities.get(row.code) ?? null } }));
}

export type AirportGroup = ReturnType<typeof summarizeAirports>[number];

export function summarizeRoutes(rows: readonly Route[]) {
  return groupFlights(rows, row => ({
    key: `${row.origin}|${row.destination}`,
    detail: { origin: row.origin, destination: row.destination, label: `${row.origin} → ${row.destination}` },
  }));
}

export type RouteGroup = ReturnType<typeof summarizeRoutes>[number];

export function hotspots<T extends { key: string; totals: FlightTotals }>(rows: readonly T[], minimum: number) {
  return rows.filter(row => row.totals.completed_flights >= minimum)
    .sort((left, right) => (
      right.totals.late_arrivals - left.totals.late_arrivals
      || (metricValue(right.totals, "late") ?? -1) - (metricValue(left.totals, "late") ?? -1)
      || right.totals.completed_flights - left.totals.completed_flights
      || left.key.localeCompare(right.key)
    ));
}

export function summarizeAirlines(rows: readonly Flight[]) {
  return groupFlights(rows, row => ({ key: row.airline, detail: row.airline }));
}

export type AirlineGroup = ReturnType<typeof summarizeAirlines>[number];

export function causesByAirline(rows: readonly CauseRow[]) {
  const groups = new Map<string, CauseRow[]>();
  for (const row of rows) {
    const group = groups.get(row.airline);
    if (group) group.push(row);
    else groups.set(row.airline, [row]);
  }
  return [...groups.entries()].sort(([left], [right]) => left.localeCompare(right))
    .map(([airline, group]) => ({ airline, causes: sumCauses(group) }));
}

function normalizePlace(value: string) {
  return value.normalize("NFKD").toUpperCase().replace(/[^A-Z0-9]/g, "");
}

export function parseRouteSearch(query: string) {
  const value = query.trim().toUpperCase();
  const codes = value.match(/^([A-Z0-9]{3})[\s-]+([A-Z0-9]{3})$/);
  const parts = codes ? codes.slice(1) : value.split(/\s*(?:→|->|—|\bTO\b)\s*|\s+-\s+/);
  const first = normalizePlace(parts.length === 2 ? parts[0] : value);
  const second = parts.length === 2 ? normalizePlace(parts[1]) : "";
  return { first, second, needsCities: first.length > 3 || second.length > 3 };
}

export function airportCities(rows: readonly Airport[]) {
  const result = new Map<string, Set<string>>();
  for (const row of rows) {
    if (!row.city) continue;
    const city = normalizePlace(row.city);
    const known = result.get(row.code);
    if (known) known.add(city);
    else result.set(row.code, new Set([city]));
  }
  return result;
}

export function matchesRoute(
  route: Pick<Route, "origin" | "destination">,
  query: ReturnType<typeof parseRouteSearch>,
  cities: ReturnType<typeof airportCities>,
) {
  function matches(code: string, term: string) {
    if (code.includes(term)) return true;
    const names = cities.get(code);
    return names ? Array.from(names).some(name => name.includes(term)) : false;
  }
  if (query.second) return matches(route.origin, query.first) && matches(route.destination, query.second);
  return matches(route.origin, query.first) || matches(route.destination, query.first);
}
