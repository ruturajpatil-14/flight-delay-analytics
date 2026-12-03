import assert from "node:assert/strict";
import test from "node:test";
import { emptyTotals, metricValue, periodRange, rollup, selectRows, sumCauses } from "./data";
import { matchesRoute, parseRouteSearch } from "./analysis";

test("rollups divide total counts and keep signed early arrivals", () => {
  const rows = [
    {period: "2026-01", year: 2026, airline: "AA", totals: {...emptyTotals(), completed_flights: 10, late_arrivals: 5, signed_arrival_delay_minutes: 10}},
    {period: "2026-02", year: 2026, airline: "DL", totals: {...emptyTotals(), completed_flights: 90, late_arrivals: 5, signed_arrival_delay_minutes: -110}},
  ];
  assert.equal(metricValue(rollup(rows), "late"), 10);
  assert.equal(metricValue(rollup(rows), "signed"), -1);
  assert.equal(metricValue(rollup(selectRows(rows, {periods: ["2026-01"], airlines: ["AA"]})), "late"), 50);
  assert.equal(metricValue(emptyTotals(), "late"), null);
});

test("reported cause totals preserve a missing value and an explicit zero", () => {
  const causes = sumCauses([{
    airline: "AA", period: "2026-01", year: 2026,
    causes: {late_aircraft_minutes: 5, carrier_minutes: 0, nas_minutes: 5, weather_minutes: null, security_minutes: null},
  }]);
  assert.equal(causes.find(cause => cause.key === "late_aircraft_minutes")?.share, 50);
  assert.equal(causes.find(cause => cause.key === "carrier_minutes")?.minutes, 0);
  assert.equal(causes.find(cause => cause.key === "weather_minutes")?.minutes, null);
  assert.equal(periodRange(["2026-01", "2026-09"]), "Jan–Sep 2026");
});

test("route search supports directional airport pairs and city names", () => {
  const route = { origin: "LAX", destination: "SFO" };
  const cities = new Map([["LAX", new Set(["LOSANGELESCA"])], ["SFO", new Set(["SANFRANCISCOCA"])]]);
  for (const query of ["LAX", "LAX SFO", "LAX → SFO", "LAX->SFO", "Los Angeles", "Los Angeles to San Francisco"]) {
    assert.ok(matchesRoute(route, parseRouteSearch(query), cities), query);
  }
  assert.equal(matchesRoute(route, parseRouteSearch("SFO LAX"), cities), false);
});
