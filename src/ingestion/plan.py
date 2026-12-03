"""Find new, unchanged, revised and interrupted BTS monthly sources."""

import hashlib
import re
from urllib.parse import urlsplit

from src.ingestion.build_bronze import STANDARD_FILENAME, file_fingerprint, inspect_source

ARCHIVE = "https://transtats.bts.gov/PREZIP"


def parse_period(value):
    if not re.fullmatch(r"[0-9]{4}-(0[1-9]|1[0-2])", value) or int(value[:4]) < 1900:
        raise ValueError(f"Invalid reporting period {value}. Use YYYY-MM.")
    return int(value[:4]), int(value[5:])


def period_label(year, month):
    return f"{year:04d}-{month:02d}"


def source_url(urls, name, year, month):
    supplied = urls.get(name, urls.get(period_label(year, month)))
    if supplied is not None:
        parsed = urlsplit(supplied)
        if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.query or parsed.fragment:
            raise ValueError(f"The source URL for {name} must be a public HTTPS archive URL without credentials or parameters.")
        return supplied
    if STANDARD_FILENAME.fullmatch(name):
        return f"{ARCHIVE}/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_{year}_{month}.zip"
    return None


def checksum(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def plan_sources(raw_dir, state, selected):
    baseline = state["current"] or {}
    successful = {
        period_label(source["year"], source["month"]): source
        for source in baseline.get("processed_sources", [])
    }
    known_names = {source["source_file"]: label for label, source in successful.items()}
    pending = set(state["pending_periods"])
    files = sorted(path for path in raw_dir.glob("*.csv") if path.is_file())
    changes, rows, seen = [], [], {}
    for path in files:
        match = STANDARD_FILENAME.fullmatch(path.name)
        hinted = period_label(*map(int, match.groups())) if match else known_names.get(path.name)
        if hinted is not None and selected and hinted not in selected:
            continue
        known = successful.get(hinted)
        source = None
        if known and file_fingerprint(path)[2] == known["bytes"] and checksum(path) == known["sha256"]:
            label = hinted
            status = "RETRY" if label in pending else "UNCHANGED"
            row = known
        else:
            source = inspect_source(path)
            label = period_label(source.year, source.month)
            status = "RETRY" if label in pending else "REVISED" if label in successful else "NEW"
            row = {
                "year": source.year, "month": source.month, "source_file": path.name,
                "sha256": source.checksum, "bytes": source.fingerprint[2], "bronze_rows": source.row_count,
            }
        if selected and label not in selected:
            continue
        if label in seen:
            raise ValueError(f"Reporting month {label} appears in both {seen[label]} and {path.name}.")
        seen[label] = path.name
        rows.append({**row, "change": status})
        if status != "UNCHANGED":
            changes.append(source or inspect_source(path))
    if missing := pending.difference(seen):
        raise ValueError(f"Retry interrupted months before publishing another release. Supply {', '.join(sorted(missing))}.")
    if missing := selected.difference(seen):
        raise ValueError(f"No CSV found for selected reporting months {', '.join(sorted(missing))}.")
    if not changes and not successful:
        raise ValueError(f"No BTS CSV files found in {raw_dir}.")
    return changes, sorted(rows, key=lambda row: (row["year"], row["month"]))
