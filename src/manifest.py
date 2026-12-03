"""Publication ledger. Only a successful event advances the released table versions."""

import json
import os
import tempfile
from datetime import datetime, timezone

from delta.tables import DeltaTable

from src.storage import table_version, versioned_delta

MANIFEST = "manifests/processed_sources"
MIRROR = "manifests/state.json"
EMPTY_STATE = {"sequence": 0, "current": None, "pending_periods": []}


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            json.dump(value, stream, indent=2, sort_keys=True, allow_nan=False)
            stream.write("\n")
        os.replace(name, path)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def read_state(spark, lakehouse):
    path = lakehouse.table(MANIFEST)
    if not DeltaTable.isDeltaTable(spark, path):
        return dict(EMPTY_STATE)
    result = versioned_delta(spark, path).orderBy("sequence", ascending=False).select("state_json").first()
    return json.loads(result["state_json"])


def read_local_state(lakehouse):
    """Read the lightweight local plan index only if it matches the Delta log."""
    if lakehouse.is_s3:
        return None
    commits = lakehouse.root / MANIFEST / "_delta_log"
    versions = [int(file.stem) for file in commits.glob("*.json") if file.stem.isdecimal()]
    if not versions:
        return None if commits.exists() else dict(EMPTY_STATE)
    try:
        mirror = json.loads((lakehouse.root / MIRROR).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return mirror["state"] if mirror.get("delta_version") == max(versions) else None


def record(spark, lakehouse, state, run_id, status, *, pending=None, current=None, detail=None):
    next_state = {
        "sequence": state["sequence"] + 1,
        "current": current if current is not None else state["current"],
        "pending_periods": sorted(set(pending)) if pending is not None else state["pending_periods"],
    }
    values = (next_state["sequence"], run_id, status, utc_now(), json.dumps(next_state, sort_keys=True), detail)
    schema = "sequence long, run_id string, status string, event_at string, state_json string, detail string"
    path = lakehouse.table(MANIFEST)
    (
        spark.createDataFrame([values], schema).coalesce(1)
        .write.format("delta").mode("append").save(path)
    )
    if not lakehouse.is_s3:
        try:
            write_json(lakehouse.root / MIRROR, {"delta_version": table_version(spark, path), "state": next_state})
        except OSError as error:
            print(f"Local planning index could not be refreshed. Delta is authoritative. {error}")
    return next_state
