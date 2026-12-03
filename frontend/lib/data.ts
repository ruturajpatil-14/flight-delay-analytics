export const TABLES = [
  "airline_delay", "delay_reason", "departure_hour", "airport_hotspots", "route_hotspots",
] as const;

export type TableName = typeof TABLES[number];

const DIMENSIONS = ["Year", "Month", "airline_code"] as const;
const FLIGHT_COLUMNS = [
  "scheduled_flights", "completed_flights", "cancelled_flights", "diverted_flights",
  "late_arrivals", "severe_arrivals", "signed_arrival_delay_minutes", "late_arrival_delay_minutes",
] as const;

export const CAUSES = [
  { key: "late_aircraft_minutes", label: "Late arriving aircraft", color: "#286b65" },
  { key: "carrier_minutes", label: "Air carrier", color: "#4b8882" },
  { key: "nas_minutes", label: "National Aviation System", color: "#7296a0" },
  { key: "weather_minutes", label: "Extreme weather", color: "#c58353" },
  { key: "security_minutes", label: "Security", color: "#ab9bb5" },
] as const;

type Field = typeof FLIGHT_COLUMNS[number];
type Cause = typeof CAUSES[number]["key"];

const COLUMNS: Record<TableName, readonly string[]> = {
  airline_delay: [...DIMENSIONS, ...FLIGHT_COLUMNS],
  delay_reason: [...DIMENSIONS, "flights_with_reported_causes", ...CAUSES.map(cause => cause.key)],
  departure_hour: [...DIMENSIONS, "departure_hour", ...FLIGHT_COLUMNS],
  airport_hotspots: [...DIMENSIONS, "airport_role", "airport_code", "city", ...FLIGHT_COLUMNS],
  route_hotspots: [...DIMENSIONS, "origin", "destination", ...FLIGHT_COLUMNS],
};

const ROUTE_DIMENSIONS = [...DIMENSIONS, "origin", "destination"] as const;
const ROUTE_HOUR_COLUMNS = [...ROUTE_DIMENSIONS, "departure_hour", ...FLIGHT_COLUMNS];
const ROUTE_CAUSE_COLUMNS = [...ROUTE_DIMENSIONS, "flights_with_reported_causes", ...CAUSES.map(cause => cause.key)];

type RouteAsset = { hours: number; causes: number; bytes: number; sha256: string };
type RouteRelease = { origins: Record<string, RouteAsset> };

export type TableInfo = { columns: string[]; rows: number; bytes: number; sha256: string };
export type Execution = {
  region: string;
  instanceType: string;
  sparkVersion: string;
  deltaVersion: string;
  pipelineSeconds: number;
  scheduledFlights: number;
  rawBytes: number;
  latestBatch?: { periods: string[]; records: number; rawBytes: number };
};

export type Manifest = {
  version: 1;
  releaseId: string;
  producedAt: string;
  origin: string;
  periods: string[];
  airlines: string[];
  airlinesByPeriod: Record<string, string[]>;
  tables: Record<TableName, TableInfo>;
  execution?: Execution;
  routeExplorer?: RouteRelease;
};

export type FlightTotals = Record<Field, number>;
export type Scope = { periods: readonly string[]; airlines: readonly string[] };
type Grain = { period: string; year: number; airline: string };
export type Flight = Grain & { totals: FlightTotals };
export type Hour = Flight & { hour: number };
export type Airport = Flight & { role: "origin" | "destination"; code: string; city: string | null };
export type Route = Flight & { origin: string; destination: string };
export type CauseRow = Grain & { causes: Record<Cause, number | null> };
type Direction = Pick<Route, "origin" | "destination">;
export type RouteHour = Hour & Direction;
export type RouteCause = CauseRow & Direction & { reportedFlights: number };
export type RouteShard = { hours: RouteHour[]; causes: RouteCause[] };

export type Datasets = {
  airline_delay: Flight[];
  delay_reason: CauseRow[];
  departure_hour: Hour[];
  airport_hotspots: Airport[];
  route_hotspots: Route[];
};

export const AIRLINE_NAMES: Record<string, string> = {
  AA: "American Airlines", AS: "Alaska Airlines", B6: "JetBlue Airways",
  DL: "Delta Air Lines", F9: "Frontier Airlines", G4: "Allegiant Air",
  HA: "Hawaiian Airlines", MQ: "Envoy Air", NK: "Spirit Airlines", OH: "PSA Airlines",
  OO: "SkyWest Airlines", UA: "United Airlines", WN: "Southwest Airlines", YX: "Republic Airways",
};

const PERIOD_PATTERN = /^[0-9]{4}-(0[1-9]|1[0-2])$/;
const CODE_PATTERN = /^[A-Z0-9]{2,6}$/;
const AIRPORT_PATTERN = /^[A-Z0-9]{3}$/;
const COUNT = new Intl.NumberFormat("en-US", { maximumFractionDigits: 0 });
const MONTH_LONG = new Intl.DateTimeFormat("en-US", { month: "long", year: "numeric", timeZone: "UTC" });
const MONTH_SHORT = new Intl.DateTimeFormat("en-US", { month: "short", timeZone: "UTC" });

function object(value: unknown): Record<string, unknown> {
  if (value === null || typeof value !== "object" || Array.isArray(value)) throw new Error("Invalid data object.");
  return value as Record<string, unknown>;
}

function text(value: unknown, field: string): string {
  if (typeof value !== "string" || value.trim() === "") throw new Error(`Invalid data field: ${field}.`);
  return value;
}

function code(value: unknown, field: string, pattern: RegExp): string {
  const result = text(value, field);
  if (!pattern.test(result)) throw new Error(`Invalid data field: ${field}.`);
  return result;
}

function numeric(value: unknown, field: string): number {
  if (typeof value !== "number" || !Number.isFinite(value)) throw new Error(`Invalid data field: ${field}.`);
  return value;
}

function integer(value: unknown, field: string, minimum = 0, maximum = Number.MAX_SAFE_INTEGER): number {
  const result = numeric(value, field);
  if (!Number.isSafeInteger(result) || result < minimum || result > maximum) {
    throw new Error(`Invalid data field: ${field}.`);
  }
  return result;
}

function codes(values: unknown, field: string, pattern: RegExp) {
  if (!Array.isArray(values)) throw new Error(`Invalid data field: ${field}.`);
  const result = values.map(value => code(value, field, pattern));
  if (new Set(result).size !== result.length) throw new Error(`Duplicate data field: ${field}.`);
  return result;
}

function requireColumns(value: unknown, columns: readonly string[], name: string) {
  if (!Array.isArray(value) || value.length !== columns.length || columns.some((field, index) => field !== value[index])) {
    throw new Error(`The data release has unexpected columns for ${name}.`);
  }
}

function parseRouteRelease(value: unknown): RouteRelease {
  const input = object(value);
  requireColumns(input.hourColumns, ROUTE_HOUR_COLUMNS, "route departure hours");
  requireColumns(input.causeColumns, ROUTE_CAUSE_COLUMNS, "route delay causes");
  const entries = Object.entries(object(input.origins));
  if (!entries.length) throw new Error("The Route Explorer release is empty.");
  const origins: RouteRelease["origins"] = {};
  for (const [name, rawInfo] of entries) {
    const origin = code(name, "route origin", AIRPORT_PATTERN);
    const info = object(rawInfo);
    origins[origin] = {
      hours: integer(info.hours, "route hour rows", 1),
      causes: integer(info.causes, "route cause rows", 1),
      bytes: integer(info.bytes, "route asset bytes", 1),
      sha256: code(info.sha256, "route checksum", /^[0-9a-f]{64}$/),
    };
  }
  return { origins };
}

export function parseManifest(value: unknown): Manifest {
  const input = object(value);
  if (input.version !== 1) throw new Error("Unsupported data release.");
  const releaseId = text(input.releaseId, "releaseId");
  const producedAt = text(input.producedAt, "producedAt");
  const origin = text(input.origin, "origin");
  if (!Number.isFinite(Date.parse(producedAt))) throw new Error("Invalid data release date.");
  const periods = codes(input.periods, "periods", PERIOD_PATTERN).sort();
  const airlines = codes(input.airlines, "airlines", CODE_PATTERN).sort();
  if (!periods.length || !airlines.length) throw new Error("The data release is empty.");

  const sourceAirlines = object(input.airlinesByPeriod);
  const airlinesByPeriod: Record<string, string[]> = {};
  for (const period of periods) {
    const available = codes(sourceAirlines[period], `airlines for ${period}`, CODE_PATTERN).sort();
    if (!available.length || available.some(airline => !airlines.includes(airline))) {
      throw new Error("The data release has inconsistent carrier coverage.");
    }
    airlinesByPeriod[period] = available;
  }

  const sourceTables = object(input.tables);
  const tables = {} as Manifest["tables"];
  for (const name of TABLES) {
    const info = object(sourceTables[name]);
    const columns = COLUMNS[name];
    requireColumns(info.columns, columns, name);
    tables[name] = {
      columns: [...columns],
      rows: integer(info.rows, `${name} rows`, 1),
      bytes: integer(info.bytes, `${name} bytes`, 1),
      sha256: code(info.sha256, `${name} checksum`, /^[0-9a-f]{64}$/),
    };
  }
  let execution: Execution | undefined;
  if (input.execution !== undefined) {
    const run = object(input.execution);
    const pipelineSeconds = numeric(run.pipelineSeconds, "pipeline duration");
    if (pipelineSeconds <= 0) throw new Error("Invalid pipeline duration.");
    execution = {
      region: text(run.region, "execution region"),
      instanceType: text(run.instanceType, "execution instance"),
      sparkVersion: text(run.sparkVersion, "Spark version"),
      deltaVersion: text(run.deltaVersion, "Delta version"),
      pipelineSeconds,
      scheduledFlights: integer(run.scheduledFlights, "scheduled flights", 1),
      rawBytes: integer(run.rawBytes, "raw files size", 1),
    };
    if (run.latestBatch !== undefined) {
      const batch = object(run.latestBatch);
      const batchPeriods = codes(batch.periods, "processed months", PERIOD_PATTERN);
      if (batchPeriods.some(period => !periods.includes(period))) throw new Error("Invalid processed months.");
      execution.latestBatch = {
        periods: batchPeriods,
        records: integer(batch.records, "processed records"),
        rawBytes: integer(batch.rawBytes, "processed input size", 0, execution.rawBytes),
      };
    }
  }
  const routeExplorer = input.routeExplorer === undefined ? undefined : parseRouteRelease(input.routeExplorer);
  return { version: 1, releaseId, producedAt, origin, periods, airlines, airlinesByPeriod, tables, execution, routeExplorer };
}

function readTotals(row: unknown[], start: number): FlightTotals {
  const counts = FLIGHT_COLUMNS.slice(0, 6).map((field, index) => integer(row[start + index], field));
  if (counts[1] > counts[0] || counts[2] > counts[0] || counts[3] > counts[0]
    || counts[4] > counts[1] || counts[5] > counts[4]) {
    throw new Error("Inconsistent flight counts in a released table.");
  }
  return {
    scheduled_flights: counts[0],
    completed_flights: counts[1],
    cancelled_flights: counts[2],
    diverted_flights: counts[3],
    late_arrivals: counts[4],
    severe_arrivals: counts[5],
    signed_arrival_delay_minutes: numeric(row[start + 6], "signed arrival delay"),
    late_arrival_delay_minutes: numeric(row[start + 7], "delay among late arrivals"),
  };
}

function readGrain(row: unknown[], manifest: Manifest): Grain {
  const year = integer(row[0], "year", 1900, 9999);
  const month = integer(row[1], "month", 1, 12);
  const period = `${year}-${String(month).padStart(2, "0")}`;
  const airline = code(row[2], "airline", CODE_PATTERN);
  if (!manifest.airlinesByPeriod[period]?.includes(airline)) {
    throw new Error("An unexpected carrier or month was found in a released table.");
  }
  return { year, period, airline };
}

function readCauses(row: unknown[], start: number): CauseRow["causes"] {
  const causes = {} as CauseRow["causes"];
  for (const [index, { key }] of CAUSES.entries()) {
    const minutes = row[start + index];
    causes[key] = minutes === null ? null : numeric(minutes, key);
    if (causes[key] !== null && causes[key] < 0) throw new Error("Invalid reported cause minutes.");
  }
  return causes;
}

function readDirection(row: unknown[]): Direction {
  return { origin: code(row[3], "origin", AIRPORT_PATTERN), destination: code(row[4], "destination", AIRPORT_PATTERN) };
}

export function parseTable<K extends TableName>(value: unknown, manifest: Manifest, name: K): Datasets[K] {
  const input = object(value);
  const info = manifest.tables[name];
  if (!Array.isArray(input.rows) || input.rows.length !== info.rows) {
    throw new Error(`Invalid row count in ${name}.`);
  }

  const results = input.rows.map((row: unknown) => {
    if (!Array.isArray(row) || row.length !== info.columns.length) throw new Error(`Invalid row in ${name}.`);
    const base = readGrain(row, manifest);
    switch (name) {
      case "airline_delay":
        return { ...base, totals: readTotals(row, 3) };
      case "departure_hour":
        return { ...base, hour: integer(row[3], "departure hour", -1, 23), totals: readTotals(row, 4) };
      case "airport_hotspots":
        if (row[3] !== "origin" && row[3] !== "destination") throw new Error("Invalid airport role.");
        return {
          ...base, role: row[3], code: code(row[4], "airport", AIRPORT_PATTERN),
          city: row[5] === null ? null : text(row[5], "city"), totals: readTotals(row, 6),
        };
      case "route_hotspots":
        return { ...base, ...readDirection(row), totals: readTotals(row, 5) };
      case "delay_reason":
        integer(row[3], "flights with reported causes");
        return { ...base, causes: readCauses(row, 4) };
    }
  });
  return results as Datasets[K];
}

export function parseRouteShard(value: unknown, manifest: Manifest, origin: string): RouteShard {
  const info = manifest.routeExplorer?.origins[origin];
  const input = object(value);
  if (!info || !Array.isArray(input.hours) || input.hours.length !== info.hours
    || !Array.isArray(input.causes) || input.causes.length !== info.causes) {
    throw new Error("Invalid Route Explorer row counts.");
  }

  function check(row: unknown, columns: number) {
    if (!Array.isArray(row) || row.length !== columns) throw new Error("Malformed Route Explorer row.");
    const direction = readDirection(row);
    if (direction.origin !== origin) throw new Error("The Route Explorer origin does not match its data file.");
    return { ...readGrain(row, manifest), ...direction };
  }

  const hours = input.hours.map((row: unknown) => {
    const base = check(row, ROUTE_HOUR_COLUMNS.length);
    const values = row as unknown[];
    return { ...base, hour: integer(values[5], "route departure hour", -1, 23), totals: readTotals(values, 6) };
  });
  const causes = input.causes.map((row: unknown) => {
    const base = check(row, ROUTE_CAUSE_COLUMNS.length);
    const values = row as unknown[];
    return {
      ...base, reportedFlights: integer(values[5], "flights with reported causes"), causes: readCauses(values, 6),
    };
  });
  return { hours, causes };
}

export function availableAirlines(manifest: Manifest, periods: readonly string[]) {
  if (!periods.length) return manifest.airlines;
  return [...new Set(periods.flatMap(period => manifest.airlinesByPeriod[period] ?? []))].sort();
}

export function selectRows<T extends Grain>(rows: readonly T[], scope: Scope) {
  if (!scope.periods.length && !scope.airlines.length) return rows;
  const periods = new Set(scope.periods);
  const airlines = new Set(scope.airlines);
  return rows.filter(row =>
    (!periods.size || periods.has(row.period)) && (!airlines.size || airlines.has(row.airline)),
  );
}

export function emptyTotals(): FlightTotals {
  return {
    scheduled_flights: 0, completed_flights: 0, cancelled_flights: 0, diverted_flights: 0,
    late_arrivals: 0, severe_arrivals: 0, signed_arrival_delay_minutes: 0, late_arrival_delay_minutes: 0,
  };
}

function addTotals(result: FlightTotals, totals: FlightTotals) {
  for (const field of FLIGHT_COLUMNS) result[field] += totals[field];
}

export function rollup(rows: readonly Flight[]) {
  const result = emptyTotals();
  for (const { totals } of rows) addTotals(result, totals);
  return result;
}

export function groupFlights<T extends Flight, D>(rows: readonly T[], dimensions: (row: T) => { key: string; detail: D }) {
  const groups = new Map<string, { key: string; detail: D; totals: FlightTotals }>();
  for (const row of rows) {
    const { key, detail } = dimensions(row);
    const group = groups.get(key);
    if (group) addTotals(group.totals, row.totals);
    else groups.set(key, { key, detail, totals: { ...row.totals } });
  }
  return [...groups.values()];
}

export const METRICS = {
  late: { label: "Late arrivals", short: "Late rate", unit: "%", numerator: "late_arrivals", denominator: "completed_flights" },
  severe: { label: "Severe delays", short: "Severe rate", unit: "%", numerator: "severe_arrivals", denominator: "completed_flights" },
  cancelled: { label: "Cancellations", short: "Cancelled", unit: "%", numerator: "cancelled_flights", denominator: "scheduled_flights" },
  diverted: { label: "Diversions", short: "Diverted", unit: "%", numerator: "diverted_flights", denominator: "scheduled_flights" },
  signed: { label: "Average arrival delay", short: "Avg. delay", unit: "min", numerator: "signed_arrival_delay_minutes", denominator: "completed_flights" },
  lateDuration: { label: "Average delay when late", short: "Avg. late delay", unit: "min", numerator: "late_arrival_delay_minutes", denominator: "late_arrivals" },
} as const satisfies Record<string, { label: string; short: string; unit: "%" | "min"; numerator: Field; denominator: Field }>;

export type Metric = keyof typeof METRICS;

export function metricValue(totals: FlightTotals, metric: Metric): number | null {
  const definition = METRICS[metric];
  const denominator = totals[definition.denominator];
  return denominator > 0 ? totals[definition.numerator] / denominator * (definition.unit === "%" ? 100 : 1) : null;
}

export function formatMetric(value: number | null, metric: Metric) {
  if (value === null) return "—";
  if (METRICS[metric].unit === "%") return `${value.toFixed(2)}%`;
  const sign = metric === "signed" && value > 0 ? "+" : "";
  return `${sign}${value.toFixed(2)} min`;
}

export function count(value: number) {
  return COUNT.format(value);
}

export function shortCount(value: number) {
  return new Intl.NumberFormat("en-US", { notation: "compact", maximumFractionDigits: 1 }).format(value);
}

function periodDate(period: string) {
  return new Date(`${period}-01T00:00:00Z`);
}

export function formatPeriod(period: string) {
  return MONTH_LONG.format(periodDate(period));
}

export function periodRange(periods: readonly string[]) {
  const first = periods[0];
  const last = periods.at(-1);
  if (!first || !last) return "No reporting periods";
  if (first === last) return formatPeriod(first);
  if (first.slice(0, 4) === last.slice(0, 4)) {
    return `${MONTH_SHORT.format(periodDate(first))}–${MONTH_SHORT.format(periodDate(last))} ${last.slice(0, 4)}`;
  }
  return `${formatPeriod(first)}–${formatPeriod(last)}`;
}

export function formatHour(hour: number) {
  return hour < 0 ? "Unknown" : `${String(hour).padStart(2, "0")}:00`;
}

export function sumCauses(rows: readonly CauseRow[]) {
  const results = CAUSES.map(cause => ({ ...cause, minutes: null as number | null, share: null as number | null }));
  for (const row of rows) {
    for (const result of results) {
      const minutes = row.causes[result.key];
      if (minutes !== null) result.minutes = (result.minutes ?? 0) + minutes;
    }
  }
  const total = results.reduce((sum, result) => sum + (result.minutes ?? 0), 0);
  for (const result of results) {
    if (total > 0 && result.minutes !== null) result.share = result.minutes / total * 100;
  }
  return results.sort((left, right) => (right.minutes ?? -1) - (left.minutes ?? -1));
}

export type CauseSummary = ReturnType<typeof sumCauses>[number];
