"""Load and check the five analytical exports without importing PySpark."""

import csv
import fcntl
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import streamlit as st

from src.contracts import (
    CAUSE_COLUMNS, CAUSE_COUNT, COUNT_COLUMNS, FLIGHT_COLUMNS, GRAINS, MINUTE_COLUMNS,
    OUTPUT_DIR, PERIOD_AIRLINE, SCHEMAS,
)
from src.route_contracts import ROUTE_CAUSES, ROUTE_GRAIN, ROUTE_HOURS, ROUTE_SCHEMAS

INTEGER = {"Year", "Month", "departure_hour", CAUSE_COUNT, *COUNT_COLUMNS}
FLOAT = {*MINUTE_COLUMNS, *CAUSE_COLUMNS}


def read_table(path: Path, name: str):
    columns = (SCHEMAS | ROUTE_SCHEMAS)[name]
    dtypes = {
        col: "int64" if col in INTEGER else "float64" if col in FLOAT else "string"
        for col in columns
    }
    with path.open(newline="", encoding="utf-8") as stream:
        if next(csv.reader(stream, strict=True), []) != list(columns):
            raise ValueError(f"{path.name} has an unexpected header.")
        stream.seek(0)
        with warnings.catch_warnings():
            warnings.simplefilter("error", pd.errors.ParserWarning)
            frame = pd.read_csv(stream, dtype=dtypes, keep_default_na=False, na_values=[""], index_col=False)
    grain = list((GRAINS | {ROUTE_CAUSES: ROUTE_GRAIN, ROUTE_HOURS: (*ROUTE_GRAIN, "departure_hour")})[name])
    if frame.empty:
        raise ValueError(f"{path.name} has no records.")
    if frame[grain].isna().any().any() or frame.duplicated(grain).any():
        raise ValueError(f"{path.name} contains missing or repeated group identifiers.")
    if not (frame["Year"].between(1900, 9999) & frame["Month"].between(1, 12)).all():
        raise ValueError(f"{path.name} contains an invalid reporting period.")
    if name == "airport_hotspots" and not frame["airport_role"].isin(("origin", "destination")).all():
        raise ValueError(f"{path.name} contains an invalid airport role.")
    if name in {"departure_hour", ROUTE_HOURS} and not frame["departure_hour"].between(-1, 23).all():
        raise ValueError(f"{path.name} contains an invalid scheduled departure hour.")

    if name in {"delay_reason", ROUTE_CAUSES}:
        minutes = frame[list(CAUSE_COLUMNS)].to_numpy()
        if np.isinf(minutes).any() or (minutes < 0).any() or (frame[CAUSE_COUNT] < 0).any():
            raise ValueError(f"{path.name} contains invalid cause counts or minutes.")
    else:
        counts = frame[list(COUNT_COLUMNS)]
        if (
            (counts < 0).any().any()
            or (counts["scheduled_flights"] <= 0).any()
            or counts.drop(columns="scheduled_flights").gt(counts["scheduled_flights"], axis=0).any().any()
            or (counts["late_arrivals"] > counts["completed_flights"]).any()
            or (counts["severe_arrivals"] > counts["late_arrivals"]).any()
            or not np.isfinite(frame[list(MINUTE_COLUMNS)].to_numpy()).all()
            or (frame["late_arrival_delay_minutes"] < 15 * counts["late_arrivals"]).any()
        ):
            raise ValueError(f"{path.name} contains invalid flight counts or delay minutes.")
    return frame


def reconcile_tables(tables):
    dimensions = list(PERIOD_AIRLINE)
    flights = list(FLIGHT_COLUMNS)
    airline = tables["airline_delay"].set_index(dimensions).sort_index()[flights]
    causes = tables["delay_reason"].set_index(dimensions).sort_index()
    if not causes.index.equals(airline.index) or (causes[CAUSE_COUNT] > airline["scheduled_flights"]).any():
        raise ValueError("delay_reason.csv disagrees with the airline reporting groups or flight counts.")

    for name, frame in (
        ("departure_hour", tables["departure_hour"]),
        ("route_hotspots", tables["route_hotspots"]),
        ("airport_hotspots (origin)", tables["airport_hotspots"].query("airport_role == 'origin'")),
        ("airport_hotspots (destination)", tables["airport_hotspots"].query("airport_role == 'destination'")),
    ):
        summary = frame.groupby(dimensions)[flights].sum().sort_index()
        if (
            not summary.index.equals(airline.index)
            or not summary[list(COUNT_COLUMNS)].equals(airline[list(COUNT_COLUMNS)])
            or not np.allclose(summary[list(MINUTE_COLUMNS)], airline[list(MINUTE_COLUMNS)], rtol=1e-10, atol=1e-8)
        ):
            raise ValueError(f"{name} totals disagree with airline_delay.csv. Regenerate all five files together.")


@st.cache_data(show_spinner=False, max_entries=4)
def _load_snapshot(snapshot):
    # The fingerprint is part of the cache key; a pipeline rerun refreshes this snapshot.
    tables = {}
    for name, path, _, _ in snapshot:
        try:
            tables[name] = read_table(path, name)
        except (OSError, ValueError, csv.Error, pd.errors.ParserWarning) as error:
            raise ValueError(f"{path.name} could not be read. {error}") from error
    reconcile_tables(tables)
    return tables


def load_tables(output_dir=OUTPUT_DIR):
    paths = {name: output_dir / f"{name}.csv" for name in SCHEMAS}
    missing = [path.name for path in paths.values() if not path.is_file()]
    if missing:
        raise ValueError(f"Missing analytical CSVs in output/: {', '.join(missing)}.")

    # Publication replaces files under the exclusive lock. Take one consistent read.
    lock_path = output_dir.parent / ".flight-analytics.lock"
    with lock_path.open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_SH)
        sidecars = {name: output_dir / "route_explorer" / f"{name}.csv" for name in ROUTE_SCHEMAS}
        found = {name: path for name, path in sidecars.items() if path.is_file()}
        if found and found.keys() != sidecars.keys():
            raise ValueError("The Route Explorer exports are incomplete. Refresh the full V2 release.")
        paths.update(found)
        snapshot = []
        for name, path in paths.items():
            stat = path.stat()
            snapshot.append((name, path, stat.st_mtime_ns, stat.st_ino))
        return _load_snapshot(tuple(snapshot))
