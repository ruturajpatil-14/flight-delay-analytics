"""Discover and validate monthly files while preserving the V1 source directory."""

import fcntl
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from sync_bts import discover, download, record
from src.ingestion.build_bronze import file_fingerprint


def read_json(path):
    if not path.is_file():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path, content):
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as temporary:
        json.dump(content, temporary, indent=2, sort_keys=True)
        temporary.write("\n")
    os.replace(temporary.name, path)


def archive_revision(url):
    """Return BTS revision validators when the archive server supplies them."""
    try:
        with urlopen(Request(url, method="HEAD"), timeout=45) as response:
            headers = response.headers
            return {key: headers[key] for key in ("ETag", "Last-Modified", "Content-Length") if key in headers}
    except HTTPError as error:
        if error.code == 404:
            return None
        if error.code == 405:
            return {}
        raise


def inventory(directory, cache, end):
    by_month = {}
    for path in sorted(directory.glob("*.csv")):
        key = str(path.resolve())
        info = cache.get(key, {})
        if info.get("fingerprint") != list(file_fingerprint(path)):
            info = cache[key] = record(path)
        if info["year"] != 2026 or info["month"] > end:
            continue
        if info["month"] in by_month:
            raise ValueError(f"Two files in {directory} report 2026-{info['month']:02d}")
        by_month[info["month"]] = {**info, "path": key}
    return by_month


def stage_sources(root, work, *, through_month=12, dry_run=False, check_bts=True):
    """Stage hard links for a run and return reporting periods and input checksums."""
    if not 1 <= through_month <= 12:
        raise ValueError("through_month must be a month from 1 to 12")
    home = root / "data" / ".v2-refresh"
    managed = home / "sources"
    managed.mkdir(parents=True, exist_ok=True)
    with (home / "source.lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        return acquire(root, work, managed, through_month, dry_run, check_bts)


def acquire(root, work, managed, through_month, dry_run, check_bts):
    index_path = managed.parent / "source-index.json"
    old = read_json(index_path)
    cached = old.get("files", {})
    monitored = old.get("archives", {})
    inputs = inventory(root / "data" / "raw", cached, through_month)
    inputs.update(inventory(managed, cached, through_month))
    links = discover() if check_bts else {}
    pending = []
    for month in range(1, through_month + 1):
        url = links.get(month)
        if url is None:
            continue
        revision = archive_revision(url)
        if revision is None:
            continue
        period = f"2026-{month:02d}"
        previous = monitored.get(period)
        current = {"url": url, "validators": revision}
        # Adopt a validated pre-existing CSV as the initial observation for that URL.
        # Subsequent validator changes are verified against the actual downloaded bytes.
        changed = month not in inputs or (previous is not None and previous != current)
        if changed:
            pending.append(period)
            if dry_run:
                continue
            try:
                with TemporaryDirectory(dir=managed, prefix=".incoming-") as temporary:
                    entry = download(url, month, Path(temporary))
                    if entry["checksum"] != inputs.get(month, {}).get("checksum"):
                        target = managed / entry["name"]
                        os.replace(Path(temporary) / entry["name"], target)
                        key = str(target.resolve())
                        entry["fingerprint"] = list(file_fingerprint(target))
                        cached[key] = entry
                        inputs[month] = {**entry, "path": key}
            except HTTPError as error:
                if error.code == 404:
                    continue
                raise
        monitored[period] = current

    if not dry_run:
        write_json(index_path, {"files": cached, "archives": monitored})

    if not inputs and not dry_run:
        raise ValueError("No validated 2026 BTS sources are available")
    snapshot = work / "inputs"
    snapshot.mkdir(parents=True, exist_ok=True)
    urls = {}
    checksums = {}
    for month, entry in sorted(inputs.items()):
        period = f"2026-{month:02d}"
        known_url = links.get(month) or monitored.get(period, {}).get("url")
        if known_url:
            urls[period] = known_url
        source = Path(entry["path"])
        destination = snapshot / source.name
        if destination.exists():
            if not destination.samefile(source):
                raise ValueError(f"The frozen run input for {period} was already replaced")
        else:
            os.link(source, destination)
        checksums[period] = entry["checksum"]
    write_json(work / "source-urls.json", urls)
    result = {"checksums": checksums, "archive_updates": pending, "missing_periods": [
        f"2026-{month:02d}" for month in range(1, through_month + 1) if month not in inputs
    ]}
    write_json(work / "sources.json", result)
    return result
