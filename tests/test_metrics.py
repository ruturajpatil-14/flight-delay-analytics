import math
import unittest

import pandas as pd

from dashboard.metrics import cause_breakdown, filter_rows, format_metric, hotspot_ranking, summarize
from src.contracts import CAUSE_COLUMNS, FLIGHT_COLUMNS


class MetricTests(unittest.TestCase):
    def test_rollup_weights_counts_and_signed_minutes_across_airlines_and_months(self):
        frame = pd.DataFrame([
            (2026, 8, "AA", 10, 10, 0, 0, 8, 0, 130, 160),
            (2026, 9, "DL", 95, 90, 4, 1, 2, 1, -60, 90),
        ], columns=["Year", "Month", "airline_code", *FLIGHT_COLUMNS])
        totals = summarize(frame).iloc[0]
        self.assertAlmostEqual(totals["late_arrival_rate"], 10.0)
        self.assertAlmostEqual(totals["severe_delay_rate"], 1.0)
        self.assertAlmostEqual(totals["cancellation_rate"], 4 / 105 * 100)
        self.assertAlmostEqual(totals["diversion_rate"], 1 / 105 * 100)
        self.assertAlmostEqual(totals["average_arrival_delay"], 0.7)
        self.assertAlmostEqual(totals["average_late_delay"], 25.0)
        self.assertEqual(filter_rows(frame, ["2026-09"], ["DL"])["scheduled_flights"].sum(), 95)
        self.assertTrue(filter_rows(frame, ["2026-08"], ["DL"]).empty)

    def test_zero_completed_and_empty_selection_are_unavailable(self):
        cancelled = pd.DataFrame([(3, 0, 3, 0, 0, 0, 0, 0)], columns=FLIGHT_COLUMNS)
        result = summarize(cancelled).iloc[0]
        self.assertEqual(result["cancellation_rate"], 100.0)
        self.assertTrue(math.isnan(result["late_arrival_rate"]))
        self.assertEqual(format_metric(result["average_arrival_delay"], "average_arrival_delay"), "N/A")
        self.assertTrue(math.isnan(summarize(cancelled.iloc[0:0]).iloc[0]["cancellation_rate"]))

    def test_cause_shares_are_weighted_by_minutes_and_preserve_missing_reports(self):
        data = pd.DataFrame(
            [("AA", 10, 0, None, 0, 0), ("AA", 0, 90, None, 0, 0), ("DL", None, None, None, None, None)],
            columns=["airline_code", *CAUSE_COLUMNS],
        )
        breakdown = cause_breakdown(data, by_airline=True).set_index(["airline_code", "cause"])
        self.assertEqual(breakdown.loc[("AA", "Late aircraft"), "share"], 10)
        self.assertEqual(breakdown.loc[("AA", "Carrier"), "share"], 90)
        self.assertEqual(breakdown.loc[("AA", "Security"), "share"], 0)
        self.assertTrue(math.isnan(breakdown.loc[("AA", "NAS"), "share"]))
        self.assertTrue(math.isnan(breakdown.loc[("DL", "Carrier"), "minutes"]))
        self.assertEqual(cause_breakdown(data)["share"].sum(), 100)
        no_minutes = data.assign(**{col: 0 for col in CAUSE_COLUMNS})
        self.assertTrue(cause_breakdown(no_minutes)["share"].isna().all())

    def test_hotspots_require_volume_and_rank_by_late_flights(self):
        frame = pd.DataFrame({
            "completed_flights": [3, 60, 300],
            "late_arrivals": [3, 50, 90],
            "late_arrival_rate": [100, 100 * 50 / 60, 30],
        })
        self.assertEqual(hotspot_ranking(frame, 50).index.tolist(), [2, 1])


if __name__ == "__main__":
    unittest.main()
