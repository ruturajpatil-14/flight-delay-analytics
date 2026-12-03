"""Fetch missing 2026 BTS releases and rebuild the dashboard after source changes."""

import argparse
import fcntl
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from html.parser import HTMLParser
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import unquote, urljoin, urlsplit
from urllib.request import urlopen
from zipfile import BadZipFile, ZipFile

from src.contracts import ROOT, SCHEMAS
from src.ingestion.build_bronze import file_fingerprint, inspect_source

INDEX = "https://transtats.bts.gov/PREZIP/"
ARCHIVE = re.compile(r"On_Time_Reporting_Carrier_On_Time_Performance_(?:1987_present|\(1987_present\))_2026_(\d{1,2})\.zip", re.I)


class ReleaseLinks(HTMLParser):
    def __init__(self):
        super().__init__()
        self.months = {}

    def handle_starttag(self, tag, attrs):
        if tag != "a":
            return
        url = urljoin(INDEX, dict(attrs).get("href") or "")
        parts = urlsplit(url)
        match = ARCHIVE.fullmatch(unquote(parts.path.split("/")[-1]))
        if not match or parts.scheme != "https" or parts.netloc not in {"transtats.bts.gov", "www.transtats.bts.gov"}:
            return
        month = int(match[1])
        if 1 <= month <= 12:
            if month in self.months and self.months[month] != url:
                raise ValueError(f"Multiple BTS archive links for 2026-{month:02}")
            self.months[month] = url


def discover():
    with urlopen(INDEX, timeout=90) as response:
        parser = ReleaseLinks()
        parser.feed(response.read().decode("utf-8-sig"))
    if not parser.months:
        raise ValueError("No 2026 releases recognized in BTS directory. Check its contents.")
    return parser.months


def record(path):
    source = inspect_source(path, strict_period=True)
    return dict(year=source.year, month=source.month, checksum=source.checksum,
                name=path.name, fingerprint=list(file_fingerprint(path)))


def download(url, month, raw):
    with tempfile.TemporaryDirectory(dir=raw, prefix=".incoming-") as directory:
        work = Path(directory)
        archive = work / "release.zip"
        with urlopen(url, timeout=120) as response, archive.open("wb") as output:
            shutil.copyfileobj(response, output)
        name = f"On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2026_{month}.csv"
        staged = work / name
        with ZipFile(archive) as zipped:
            members = [m for m in zipped.infolist() if m.filename.lower().endswith(".csv")]
            if len(members) != 1 or members[0].file_size > 2 * 1024**3:
                raise ValueError("Expected one monthly BTS CSV below 2 GiB")
            with zipped.open(members[0]) as stream, staged.open("wb") as output:
                shutil.copyfileobj(stream, output)
        entry = record(staged)
        # Link a complete validated file, refusing to replace any existing source.
        os.link(staged, raw / name)
    entry["fingerprint"] = list(file_fingerprint(raw / name))
    return entry


def save(path, state):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2, sort_keys=True))
    tmp.replace(path)


def sync(root=ROOT, start=1):
    if not 1 <= start <= 12:
        raise ValueError("Start month must be 1 through 12 in 2026")
    data = root / "data"
    raw = data / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    with (data / ".bts-sync.lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        reconcile(root, raw, start)


def reconcile(root, raw, start):
    state_path = raw.parent / ".bts-2026.json"
    state = json.loads(state_path.read_text()) if state_path.exists() else {}
    files = {}
    months = {}
    for path in sorted(raw.glob("*.csv")):
        entry = state.get("files", {}).get(path.name)
        if not entry or entry["fingerprint"] != list(file_fingerprint(path)):
            entry = record(path)
        files[path.name] = entry
        if entry["year"] == 2026:
            month = entry["month"]
            if month in months:
                raise ValueError(f"Two raw files report 2026-{month:02}")
            months[month] = entry
    state["files"] = files
    save(state_path, state)
    if state.get("processing"):
        process(root, raw, state_path, state, months)
    missing = sorted(set(range(start, 13)) - months.keys())
    releases = discover() if missing else {}
    for month in missing:
        if month not in releases:
            print(f"2026-{month:02} pending publication", flush=True)
            continue
        try:
            entry = download(releases[month], month, raw)
        except HTTPError as error:
            if error.code == 404:
                print(f"2026-{month:02} archive pending", flush=True)
                continue
            raise
        except (ValueError, BadZipFile) as error:
            raise ValueError(f"Invalid 2026-{month:02} release: {error}") from error
        files[entry["name"]] = months[month] = entry
        save(state_path, state)
        print(f"Published {entry['name']}", flush=True)

    process(root, raw, state_path, state, months)


def process(root, raw, state_path, state, months):
    manifest = {e["name"]: e["checksum"] for e in months.values()}
    exports = [root / "output" / f"{name}.csv" for name in SCHEMAS]
    published = [list(file_fingerprint(p)) for p in exports if p.is_file()]
    if not manifest or (state.get("processed") == manifest and len(published) == len(exports)
                        and state.get("exports") == published and not state.get("processing")):
        print("No pending processing", flush=True)
        return
    state["processing"] = manifest
    save(state_path, state)
    # Freeze the selected year for this run while keeping all Delta layers under data/.
    with tempfile.TemporaryDirectory(dir=raw.parent, prefix=".bts-input-") as inputs:
        for name in manifest:
            os.link(raw / name, Path(inputs) / name)
        subprocess.run([sys.executable, "-u", str(root / "run_pipeline.py"), "--raw-dir", inputs],
                       cwd=root, check=True)
    state["exports"] = [list(file_fingerprint(p)) for p in exports]
    state.pop("processing")
    state["processed"] = manifest
    save(state_path, state)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start-month", type=int, default=os.getenv("BTS_START_MONTH", "1"))
    sync(start=parser.parse_args().start_month)
