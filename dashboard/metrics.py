"""Calculate rates only after summing the additive CSV columns."""

import pandas as pd

from src.contracts import CAUSES, CAUSE_COLUMNS, FLIGHT_COLUMNS

METRICS = {
    "late_arrival_rate": ("Late arrivals", "late_arrivals", "completed_flights", "%"),
    "severe_delay_rate": ("Severe delays", "severe_arrivals", "completed_flights", "%"),
    "cancellation_rate": ("Cancellations", "cancelled_flights", "scheduled_flights", "%"),
    "diversion_rate": ("Diversions", "diverted_flights", "scheduled_flights", "%"),
    "average_arrival_delay": (
        "Average signed arrival delay", "signed_arrival_delay_minutes", "completed_flights", "min",
    ),
    "average_late_delay": (
        "Average delay among late arrivals", "late_arrival_delay_minutes", "late_arrivals", "min",
    ),
}


def period_keys(frame):
    return frame["Year"].astype(str) + "-" + frame["Month"].astype(str).str.zfill(2)


def filter_rows(frame, periods=(), airlines=()):
    if periods:
        frame = frame.loc[period_keys(frame).isin(periods)]
    if airlines:
        frame = frame.loc[frame["airline_code"].isin(airlines)]
    return frame


def add_metrics(totals):
    result = totals.copy()
    for key, (_, numerator, denominator, unit) in METRICS.items():
        valid_denominator = result[denominator].where(result[denominator] > 0)
        result[key] = result[numerator].div(valid_denominator) * (100 if unit == "%" else 1)
    return result


def summarize(frame, by=(), *, include_city=False):
    if not by:
        totals = frame[list(FLIGHT_COLUMNS)].sum().to_frame().T
        return add_metrics(totals)
    grouped = frame.groupby(list(by), sort=False)
    totals = grouped[list(FLIGHT_COLUMNS)].sum()
    if include_city:
        # Choose a stable descriptive label while keeping all records for each code.
        totals["city"] = grouped["city"].max()
    return add_metrics(totals.reset_index())


def summarize_causes(frame, *, by_airline=False):
    minutes = frame[list(CAUSE_COLUMNS)].astype("float64")
    totals = (
        minutes.groupby(frame["airline_code"]).sum(min_count=1).reset_index()
        if by_airline else minutes.sum(min_count=1).to_frame().T
    )
    reported_minutes = totals[list(CAUSE_COLUMNS)].sum(axis=1, min_count=1)
    denominator = reported_minutes.where(reported_minutes > 0)
    for column in CAUSE_COLUMNS:
        totals[f"{column}_share"] = totals[column].div(denominator) * 100
    return totals


def cause_breakdown(frame, *, by_airline=False):
    totals = summarize_causes(frame, by_airline=by_airline)
    parts = []
    for _, column, label in CAUSES:
        columns = ["airline_code", column, f"{column}_share"] if by_airline else [column, f"{column}_share"]
        part = totals[columns].rename(columns={column: "minutes", f"{column}_share": "share"})
        parts.append(part.assign(cause=label))
    return pd.concat(parts, ignore_index=True)


def hotspot_ranking(frame, minimum):
    # Late-arrival count reflects both exposure and lateness. Rate breaks count ties.
    return frame.loc[frame["completed_flights"] >= minimum].sort_values(
        ["late_arrivals", "late_arrival_rate", "completed_flights"],
        ascending=False,
        kind="stable",
    )


def format_metric(value, metric):
    if pd.isna(value):
        return "N/A"
    unit = METRICS[metric][3]
    if unit == "%":
        return f"{value:,.2f}%"
    sign = "+" if metric == "average_arrival_delay" else ""
    return f"{value:{sign},.2f} min"
