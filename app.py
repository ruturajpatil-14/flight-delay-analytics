"""Streamlit entry point. The dashboard reads analytical CSVs only."""

from datetime import date
import os
from pathlib import Path

import streamlit as st

from dashboard import views
from dashboard.data import load_tables
from dashboard.metrics import filter_rows, period_keys
from src.contracts import OUTPUT_DIR, SCHEMAS
from src.route_contracts import ROUTE_SCHEMAS

PAGES = {
    "Overview": views.overview,
    "Departure Hour": views.departure_hour,
    "Airport Hotspots": views.airport_hotspots,
    "Route Hotspots": views.route_hotspots,
    "Delay Reasons": views.delay_reasons,
    "Airline Reliability": views.airline_reliability,
}
FILTER_KEYS = (
    "periods", "airlines", "hour_metric", "hour_min", "airport_role", "airport_code", "airport_min",
    "route_origin", "route_destination", "route_min", "route_search", "cause_scope", "cause_measure",
    "airline_metric", "airline_order",
)
STYLE = """
<style>
  .block-container {max-width: 1460px; padding-top: 2.85rem; padding-bottom: 2.5rem;}
  [data-testid="stMain"] h1 {letter-spacing: -0.042em; padding-bottom: 0.2rem;}
  [data-testid="stMain"] h2, [data-testid="stMain"] h3 {letter-spacing: -0.025em;}
  [data-testid="stMetric"] {background: white; border-radius: 0.85rem; border-color: #dce6ee;}
  [data-testid="stMetricValue"] {font-variant-numeric: tabular-nums; font-weight: 660;}
  [data-testid="stMetricLabel"] {min-height: 2.35rem; align-items: flex-start;}
  [data-testid="stMetricLabel"] div, [data-testid="stMetricLabel"] p {
    white-space: normal; overflow: visible; text-overflow: clip;
  }
  [data-testid="stSidebar"] h2 {font-size: 1.1rem; letter-spacing: -0.015em;}
  [data-testid="stCaptionContainer"] {line-height: 1.45;}
  @media (max-width: 650px) {
    .block-container {padding-top: 3.25rem; padding-left: 1rem; padding-right: 1rem;}
    [data-testid="stMain"] h1 {font-size: 2rem;}
    :is(.st-key-overview-kpis, .st-key-route-kpis) [data-testid="stHorizontalBlock"] {
      flex-wrap: wrap; gap: 0.65rem;
    }
    :is(.st-key-overview-kpis, .st-key-route-kpis) [data-testid="stColumn"] {
      min-width: calc(50% - 0.4rem); width: auto;
    }
    [data-testid="stMetricValue"] {font-size: 1.35rem;}
  }
</style>
"""


def month_label(key):
    year, month = map(int, key.split("-"))
    return date(year, month, 1).strftime("%B %Y")


def period_label(periods):
    if len(periods) == 1:
        return month_label(periods[0])
    first, last = map(month_label, (periods[0], periods[-1]))
    return f"{first} – {last} ({len(periods)} reporting months)"


def clear_filters():
    for key in FILTER_KEYS:
        st.session_state.pop(key, None)


def multiselect(label, options, key, *, format_func=str, placeholder):
    if key in st.session_state:
        retained = [value for value in st.session_state[key] if value in options]
        if retained != st.session_state[key]:
            st.session_state[key] = retained
    return st.sidebar.multiselect(
        label, options, format_func=format_func, key=key, placeholder=placeholder,
    )


def publication_signature(output_dir=OUTPUT_DIR):
    signature = []
    paths = [output_dir / f"{name}.csv" for name in SCHEMAS]
    paths.extend(output_dir / "route_explorer" / f"{name}.csv" for name in ROUTE_SCHEMAS)
    for path in paths:
        try:
            stat = path.stat()
            signature.append((stat.st_ino, stat.st_mtime_ns))
        except FileNotFoundError:
            signature.append(None)
    return tuple(signature)


@st.fragment(run_every="30s")
def watch_publication(displayed, output_dir):
    if publication_signature(output_dir) != displayed:
        st.rerun()


def main():
    st.set_page_config(page_title="Flight Delay Analytics", layout="wide", initial_sidebar_state="auto")
    st.html(STYLE)
    st.sidebar.header("Flight Delay Analytics")
    page = st.sidebar.radio("Analysis page", tuple(PAGES), label_visibility="collapsed", key="page")
    st.sidebar.divider()
    st.sidebar.subheader("Filters")

    output_dir = Path(os.getenv("FLIGHT_DASHBOARD_OUTPUT_DIR", str(OUTPUT_DIR))).resolve()
    watch_publication(publication_signature(output_dir), output_dir)
    try:
        tables = load_tables(output_dir)
    except (OSError, ValueError) as error:
        st.title("Flight Delay Analytics")
        st.error(str(error))
        st.markdown("From the project directory, regenerate the five analytical CSVs:")
        st.code("python3 run_pipeline.py", language="bash")
        st.stop()

    airline_data = tables["airline_delay"]
    available_periods = sorted(period_keys(airline_data).unique())
    periods = multiselect(
        "Reporting year/month", available_periods, "periods",
        format_func=month_label, placeholder="All reporting months",
    )
    period_airlines = sorted(filter_rows(airline_data, periods)["airline_code"].unique())
    airlines = multiselect("Airline", period_airlines, "airlines", placeholder="All airlines")
    st.sidebar.button("Reset filters", key="reset_filters", on_click=clear_filters, width="stretch")
    st.sidebar.divider()
    st.sidebar.caption("U.S. Bureau of Transportation Statistics · Reporting carrier data")

    filtered = {key: filter_rows(frame, periods, airlines) for key, frame in tables.items()}
    if filtered["airline_delay"].empty:
        st.title(page if page != "Overview" else "Flight Delay Analytics")
        views.no_data()
        return
    active_periods = sorted(period_keys(filtered["airline_delay"]).unique())
    PAGES[page](filtered, period_label(active_periods))


if __name__ == "__main__":
    main()
