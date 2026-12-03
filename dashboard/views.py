"""Six views over the month- and airline-filtered analytical tables."""

import pandas as pd
import streamlit as st

from dashboard.charts import AMBER, BLUE, airport_scatter, cause_chart, hour_chart, ranked_flights
from dashboard.metrics import (
    METRICS, cause_breakdown, format_metric, hotspot_ranking, period_keys, summarize,
)
from src.contracts import UNKNOWN_HOUR
from src.route_contracts import ROUTE_CAUSES, ROUTE_HOURS

AIRLINES_2026 = {
    "AA": "American Airlines", "AS": "Alaska Airlines", "B6": "JetBlue Airways",
    "DL": "Delta Air Lines", "F9": "Frontier Airlines", "G4": "Allegiant Air",
    "HA": "Hawaiian Airlines", "MQ": "Envoy Air", "NK": "Spirit Airlines",
    "OH": "PSA Airlines", "OO": "SkyWest Airlines", "UA": "United Airlines",
    "WN": "Southwest Airlines", "YX": "Republic Airways",
}
DEFAULT_AIRPORT_MIN = 100
DEFAULT_ROUTE_MIN = 50
LATE_RATE = "late_arrival_rate"
SIGNED_DELAY = "average_arrival_delay"
CANCELLATION = "cancellation_rate"
SEVERE_RATE = "severe_delay_rate"

LABELS = {
    "airline_code": "Airline",
    "airline_name": "Reporting carrier",
    "airport_code": "Airport",
    "city": "City",
    "route": "Route",
    "period": "Reporting month",
    "hour_label": "Local hour",
    "scheduled_flights": "Scheduled flights",
    "completed_flights": "Completed flights",
    "late_arrivals": "Late arrivals (flights)",
    "diverted_flights": "Diverted flights",
    "cause": "BTS cause",
    "minutes": "Reported minutes",
    "share": "Share of minutes",
    **{
        key: f"{label} ({unit})"
        for key, (label, _, _, unit) in METRICS.items()
    },
}
PUNCTUALITY_COLUMNS = (
    "scheduled_flights", "completed_flights", LATE_RATE, SEVERE_RATE, CANCELLATION, "late_arrivals",
)


def no_data():
    st.info("No data available for this selection.")


def chart(fig, key):
    st.plotly_chart(
        fig, key=key, theme=None,
        config={"displaylogo": False, "displayModeBar": False, "responsive": True},
    )


def table(frame, columns, *, key):
    data = frame.loc[:, list(columns)].rename(columns=LABELS)
    formatters = {
        LABELS[col]: (lambda value, metric=col: format_metric(value, metric))
        for col in columns if col in METRICS
    }
    if "share" in columns:
        formatters[LABELS["share"]] = "{:.2f}%"
    for col in columns:
        if col.endswith("_flights") or col in ("late_arrivals", "minutes"):
            formatters[LABELS[col]] = "{:,.0f}"
    # Styling formats the displayed values while keeping numeric columns sortable.
    st.dataframe(
        data.style.format(formatters, na_rep="N/A"),
        hide_index=True, width="stretch", height=min(400, 40 + 35 * len(frame)), key=key,
    )


def select_available(parent, label, options, key, *, placeholder=None):
    if st.session_state.get(key) not in options:
        st.session_state.pop(key, None)
    return parent.selectbox(label, options, index=None, placeholder=placeholder, key=key)


def hours_summary(frame):
    return summarize(frame, ("departure_hour",)).sort_values("departure_hour")


def hour_extrema(hours, metric, minimum):
    sample_size = "scheduled_flights" if metric == CANCELLATION else "completed_flights"
    eligible = hours.loc[hours[sample_size] >= minimum].dropna(subset=[metric])
    if len(eligible) < 2 or eligible[metric].max() == eligible[metric].min():
        return []
    return [
        ("Highest", eligible.loc[eligible[metric].idxmax()], AMBER),
        ("Lowest", eligible.loc[eligible[metric].idxmin()], BLUE),
    ]


def airport_summary(frame, role):
    return summarize(frame.loc[frame["airport_role"] == role], ("airport_code",), include_city=True)


def route_summary(frame):
    rows = summarize(frame, ("origin", "destination"))
    return rows.assign(route=rows["origin"] + " → " + rows["destination"])


def metric_cards(totals):
    with st.container(key="overview-kpis"):
        specs = (
            (LATE_RATE, "Share of completed flights arriving 15 or more minutes late."),
            (SEVERE_RATE, "Share of completed flights arriving 60 or more minutes late."),
            (CANCELLATION, "Share of scheduled flights cancelled."),
            (SIGNED_DELAY, "Early arrivals lower this mean. Only completed flights are included."),
        )
        for card, (metric, help_text) in zip(st.columns(4), specs):
            card.metric(METRICS[metric][0], format_metric(totals[metric], metric), help=help_text, border=True)


def overview(tables, period_label):
    totals = summarize(tables["airline_delay"]).iloc[0]
    st.title("Flight Delay Analytics")
    st.markdown(
        f"**{period_label}** · **{int(totals['scheduled_flights']):,}** scheduled flights"
        f" · **{int(totals['completed_flights']):,}** completed flights"
    )
    metric_cards(totals)
    hours = hours_summary(tables["departure_hour"])
    unknown = int(hours.loc[hours["departure_hour"] == UNKNOWN_HOUR, "scheduled_flights"].sum())
    hours = hours.loc[hours["departure_hour"] != UNKNOWN_HOUR]
    extrema = hour_extrema(hours, LATE_RATE, 100)
    with st.container(border=True):
        st.subheader("Late arrivals by departure hour")
        st.caption("Scheduled departures grouped by the origin airport’s local time.")
        if hours[LATE_RATE].notna().any():
            chart(hour_chart(hours, LATE_RATE, height=270), "overview_hour")
        else:
            no_data()
        if unknown:
            st.caption(f"{unknown:,} flights with missing or invalid scheduled times are omitted from this chart.")

    airports = hotspot_ranking(airport_summary(tables["airport_hotspots"], "destination"), DEFAULT_AIRPORT_MIN)
    routes = hotspot_ranking(route_summary(tables["route_hotspots"]), DEFAULT_ROUTE_MIN)
    causes = cause_breakdown(tables["delay_reason"])

    airport_panel, route_panel = st.columns(2)
    with airport_panel.container(border=True):
        st.subheader("Arrival airport hotspots")
        st.caption(f"Ranked by late flights · At least {DEFAULT_AIRPORT_MIN:,} completed")
        if airports.empty:
            no_data()
        else:
            chart(ranked_flights(airports, "airport_code", "late_arrivals", limit=6), "overview_airport")
    with route_panel.container(border=True):
        st.subheader("Directional route hotspots")
        st.caption(f"Ranked by late flights · At least {DEFAULT_ROUTE_MIN:,} completed")
        if routes.empty:
            no_data()
        else:
            chart(ranked_flights(routes, "route", "late_arrivals", limit=6), "overview_route")

    cause_panel, insight_panel = st.columns(2)
    with cause_panel.container(border=True):
        st.subheader("Reported delay causes")
        st.caption("Share of recorded delay-cause minutes.")
        if causes["share"].notna().any():
            chart(cause_chart(causes, "share"), "overview_causes")
        else:
            st.info("Cause shares are N/A when no positive cause minutes were reported.")
    with insight_panel.container(border=True):
        st.subheader("What stands out")
        if extrema:
            high, low = extrema[0][1], extrema[1][1]
            gap = high[LATE_RATE] - low[LATE_RATE]
            st.markdown(
                f"**{int(high['departure_hour']):02d}:00** had a late arrival rate of "
                f"**{format_metric(high[LATE_RATE], LATE_RATE)}**, {gap:.2f} percentage points above "
                f"**{int(low['departure_hour']):02d}:00**. Both hours had at least 100 completed flights."
            )
        if not routes.empty:
            route = routes.iloc[0]
            st.markdown(
                f"**{route['route']}** led eligible routes with **{int(route['late_arrivals']):,}** "
                f"late arrivals out of {int(route['completed_flights']):,} completed flights."
            )
        if causes["share"].notna().any():
            cause = causes.loc[causes["share"].idxmax()]
            st.markdown(f"**{cause['cause']}** accounted for **{cause['share']:.2f}%** of reported cause minutes.")
        if not extrema and routes.empty and not causes["share"].notna().any():
            no_data()


def departure_hour(tables, _):
    st.title("Departure Hour Analysis")
    st.caption("Times are scheduled departures in each origin airport’s local time. Midnight (2400) appears at 00:00.")
    left, right = st.columns(2)
    metric = left.selectbox(
        "Metric", (LATE_RATE, SEVERE_RATE, CANCELLATION, SIGNED_DELAY),
        format_func=lambda key: LABELS[key], key="hour_metric",
    )
    sample = "scheduled" if metric == CANCELLATION else "completed"
    minimum = right.number_input(
        f"Minimum {sample} flights to highlight an hour", min_value=1, value=100, step=10, key="hour_min",
    )
    hours = hours_summary(tables["departure_hour"])
    known = hours.loc[hours["departure_hour"] != UNKNOWN_HOUR]
    unknown = int(hours.loc[hours["departure_hour"] == UNKNOWN_HOUR, "scheduled_flights"].sum())
    highlights = hour_extrema(known, metric, minimum)
    if known[metric].notna().any():
        chart(hour_chart(known, metric, highlights, height=360), "departure_hour")
    else:
        no_data()
    if highlights:
        highest, lowest = highlights[0][1], highlights[1][1]
        st.caption(
            f"Highest at {int(highest['departure_hour']):02d}:00 ({format_metric(highest[metric], metric)}). "
            f"Lowest at {int(lowest['departure_hour']):02d}:00 ({format_metric(lowest[metric], metric)})."
        )
    elif known[metric].notna().any():
        st.caption("Highlights require at least two eligible hours with different values.")
    if unknown:
        st.warning(f"{unknown:,} scheduled flights have missing or invalid times. They appear as Unknown in the table.")
    hours["hour_label"] = hours["departure_hour"].map(
        lambda hour: "Unknown" if hour == UNKNOWN_HOUR else f"{hour:02d}:00"
    )
    table(hours, ("hour_label", *PUNCTUALITY_COLUMNS, SIGNED_DELAY), key="hour_table")


def airport_hotspots(tables, _):
    st.title("Airport Hotspots")
    role_control, code_control, volume_control = st.columns(3)
    role = role_control.radio(
        "Airport role", ("destination", "origin"), format_func=str.title, horizontal=True, key="airport_role",
    )
    airports = airport_summary(tables["airport_hotspots"], role)
    code = select_available(
        code_control, "Airport", sorted(airports["airport_code"]), "airport_code", placeholder="All airports",
    )
    minimum = volume_control.number_input(
        "Minimum completed flights", min_value=1, value=DEFAULT_AIRPORT_MIN, step=25, key="airport_min",
    )
    st.caption(
        "Flights departing this airport that subsequently arrived late."
        if role == "origin" else "Flights arriving at this airport late."
    )
    if code:
        airports = airports.loc[airports["airport_code"] == code]
    ranked = hotspot_ranking(airports, minimum)
    if ranked.empty:
        no_data()
        return
    left, right = st.columns(2)
    with left.container(border=True):
        st.subheader("Airports by late arrivals")
        chart(ranked_flights(ranked, "airport_code", "late_arrivals"), "airport_rank")
    with right.container(border=True):
        st.subheader("Flight volume and late arrival rate")
        chart(airport_scatter(ranked), "airport_scatter")
    table(ranked, ("airport_code", "city", *PUNCTUALITY_COLUMNS), key="airport_table")


def route_hotspots(tables, _):
    st.title("Route Hotspots")
    st.caption("Origin and destination define the direction of each nonstop route.")
    routes = route_summary(tables["route_hotspots"])
    left, middle, right = st.columns(3)
    origin = select_available(
        left, "Origin airport", sorted(routes["origin"].unique()), "route_origin", placeholder="All origins",
    )
    destination = select_available(
        middle, "Destination airport", sorted(routes["destination"].unique()),
        "route_destination", placeholder="All destinations",
    )
    minimum = right.number_input(
        "Minimum completed flights for ranking", min_value=1, value=DEFAULT_ROUTE_MIN, step=10, key="route_min",
    )
    if origin:
        routes = routes.loc[routes["origin"] == origin]
    if destination:
        routes = routes.loc[routes["destination"] == destination]
    if routes.empty:
        no_data()
        return
    if origin and destination:
        row = routes.iloc[0]
        st.subheader(row["route"])
        st.markdown(
            f"**{int(row['scheduled_flights']):,}** scheduled · **{int(row['completed_flights']):,}** completed"
            f" · **{int(row['late_arrivals']):,}** late arrivals"
        )
        metrics = (LATE_RATE, SEVERE_RATE, CANCELLATION, SIGNED_DELAY)
        with st.container(key="route-kpis"):
            for col, metric in zip(st.columns(4), metrics):
                col.metric(METRICS[metric][0], format_metric(row[metric], metric), border=True)
        if ROUTE_HOURS in tables and ROUTE_CAUSES in tables:
            route_details(tables, origin, destination, minimum)

    ranked = hotspot_ranking(routes, minimum)
    if ranked.empty:
        st.info(f"No routes meet the {minimum:,} completed-flight minimum for the ranking.")
    else:
        with st.container(border=True):
            st.subheader("Routes by late arrivals")
            st.caption("The ranking reflects both traffic volume and late arrival performance.")
            chart(ranked_flights(ranked, "route", "late_arrivals"), "route_rank")

    st.subheader("Compare routes")
    st.caption("The comparison includes routes at every flight volume.")
    search = st.text_input("Search routes", placeholder="Airport code or route", key="route_search").strip().upper()
    if search:
        normalized = search.replace("->", "→").replace(" ", "")
        routes = routes.loc[routes["route"].str.replace(" ", "", regex=False).str.contains(normalized, regex=False)]
    if routes.empty:
        no_data()
        return
    table(
        routes.sort_values("late_arrivals", ascending=False),
        ("route", *PUNCTUALITY_COLUMNS, SIGNED_DELAY), key="route_table",
    )


def route_details(tables, origin, destination, minimum):
    def selected(name):
        frame = tables[name]
        return frame.loc[frame["origin"].eq(origin) & frame["destination"].eq(destination)]

    flights = selected("route_hotspots")
    by_airline = summarize(flights, ("airline_code",)).sort_values("scheduled_flights", ascending=False)
    st.subheader("Airlines on this route")
    st.caption("Flight counts show the sample size for each rate.")
    table(by_airline, ("airline_code", *PUNCTUALITY_COLUMNS, SIGNED_DELAY), key="route_airlines")
    by_month = summarize(flights, ("Year", "Month"))
    by_month["period"] = period_keys(by_month)
    st.subheader("Monthly route trends")
    table(by_month.sort_values("period"), ("period", "scheduled_flights", LATE_RATE, SIGNED_DELAY),
          key="route_months")

    hours = hours_summary(selected(ROUTE_HOURS))
    hours = hours.loc[hours["departure_hour"] != UNKNOWN_HOUR]
    st.subheader("Delay by local departure hour")
    st.caption("Historical late arrivals by scheduled time at the origin airport.")
    if hours[LATE_RATE].notna().any():
        chart(hour_chart(hours, LATE_RATE, hour_extrema(hours, LATE_RATE, minimum)), "route_hours")
    else:
        no_data()

    causes = cause_breakdown(selected(ROUTE_CAUSES))
    st.subheader("Reported route delay causes")
    if causes["share"].notna().any():
        chart(cause_chart(causes, "share"), "route_causes")
    else:
        no_data()


def delay_reasons(tables, _):
    st.title("Delay Reasons")
    st.caption(
        "BTS categories describe reported delay minutes. They are operational attributions and can overlap "
        "in origin. For example, weather disruption can carry forward as late-aircraft or NAS minutes."
    )
    scope, display = st.columns(2)
    by_airline = scope.radio(
        "Breakdown", ("Overall", "By airline"), horizontal=True, key="cause_scope",
    ) == "By airline"
    metric = display.radio(
        "Measure", ("share", "minutes"),
        format_func={"share": "Share of reported minutes", "minutes": "Reported minutes"}.get,
        horizontal=True, key="cause_measure",
    )
    breakdown = cause_breakdown(tables["delay_reason"], by_airline=by_airline)
    if breakdown[metric].notna().any():
        chart(cause_chart(breakdown, metric, by_airline=by_airline), "delay_causes")
    else:
        st.info("Reported values are N/A for this selection.")
    if by_airline:
        st.caption("Each airline’s share uses its own total reported cause minutes.")
    columns = ("airline_code", "cause", "minutes", "share") if by_airline else ("cause", "minutes", "share")
    order = ["airline_code", "minutes"] if by_airline else ["minutes"]
    table(breakdown.sort_values(order, ascending=[True, False] if by_airline else False), columns, key="cause_table")


def airline_reliability(tables, _):
    st.title("Airline Reliability")
    st.caption("Airlines operate different routes and schedules. These historical comparisons are unadjusted.")
    data = tables["airline_delay"]
    airlines = summarize(data, ("airline_code",))
    if data["Year"].eq(2026).all():
        airlines["airline_name"] = airlines["airline_code"].map(AIRLINES_2026)
    else:
        airlines["airline_name"] = pd.NA
    left, right = st.columns(2)
    metric = left.selectbox(
        "Rank by", (LATE_RATE, SEVERE_RATE, CANCELLATION, SIGNED_DELAY, "average_late_delay", "completed_flights"),
        format_func=LABELS.get, key="airline_metric",
    )
    order = right.radio("Sort order", ("Lowest first", "Highest first"), horizontal=True, key="airline_order")
    ranked = airlines.sort_values([metric, "airline_code"], ascending=[order == "Lowest first", True])
    if ranked[metric].notna().any():
        chart(ranked_flights(ranked, "airline_code", metric, limit=len(ranked)), "airline_rank_chart")
    else:
        st.info("The selected metric is N/A.")
    table(
        ranked, ("airline_code", "airline_name", *PUNCTUALITY_COLUMNS, SIGNED_DELAY, "average_late_delay"),
        key="airline_table",
    )
