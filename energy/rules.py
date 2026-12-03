"""Validate raw messages and resolve revision precedence for one batch."""

import json
import math
from datetime import datetime, timedelta, timezone

from energy.generate import INTERVAL, RIYADH, utc_text

REQUIRED = ("event_id", "meter_id", "interval_start", "received_at", "kwh", "revision")
LATE_GRACE = timedelta(minutes=15)


def timestamp(value):
    if not isinstance(value, str):
        raise ValueError("time must be an ISO-8601 string")
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise ValueError("time zone is required")
    try:
        return parsed.astimezone(timezone.utc)
    except OverflowError as error:
        raise ValueError("timestamp is outside the UTC range") from error


def reading_key(row):
    return row["meter_id"], row["interval_start"]


def revision_key(row):
    return *reading_key(row), row["revision"]


def validate(event, meters, start, end, available):
    missing = [name for name in REQUIRED if event.get(name) is None or event[name] == ""]
    if missing:
        return "missing_required:" + ",".join(missing)
    if not isinstance(event["event_id"], str) or not event["event_id"].strip():
        return "invalid_event_id"
    if not isinstance(event["meter_id"], str) or event["meter_id"] not in meters:
        return "unknown_meter"
    try:
        interval = timestamp(event["interval_start"])
        received = timestamp(event["received_at"])
    except ValueError:
        return "invalid_timestamp"
    if interval.minute % 15 or interval.second or interval.microsecond:
        return "unaligned_interval"
    if not start <= interval.astimezone(RIYADH).date() < end:
        return "interval_outside_observation_days"
    if not interval + INTERVAL <= received <= available:
        return "invalid_receive_time"
    if type(event["revision"]) is not int or not 1 <= event["revision"] < 2**63:
        return "invalid_revision"
    kwh = event["kwh"]
    if type(kwh) not in (int, float) or abs(kwh) > 1e100 or not math.isfinite(kwh):
        return "invalid_kwh"
    if kwh < 0:
        return "negative_kwh"
    return None


def classify(raw_rows, prior_revisions, seen_ids, meters, start, end, batch):
    available = timestamp(batch["available_at"])
    # Process lines in source order. The first valid value at a revision is immutable.
    by_revision = {revision_key(row): row for row in prior_revisions}
    best = {}
    for row in prior_revisions:
        key = reading_key(row)
        if key not in best or row["revision"] > best[key]["revision"]:
            best[key] = row
    previous = best.copy()
    accepted, rejected, new_ids = [], [], []
    duplicates = late = conflicts = 0
    for raw in raw_rows:
        event = raw["event"]
        provenance = {"batch_id": batch["batch_id"], "source_line": raw["source_line"]}
        event_id = event.get("event_id") if isinstance(event, dict) else None
        if isinstance(event_id, str) and event_id.strip():
            if event_id in seen_ids:
                duplicates += 1
                continue
            seen_ids.add(event_id)
            new_ids.append(event_id)
        reason = validate(event, meters, start, end, available) if isinstance(event, dict) else "invalid_json_object"
        if reason:
            rejected.append({**provenance, "event_id": event_id if isinstance(event_id, str) else None, "reason": reason})
            continue
        interval = timestamp(event["interval_start"])
        received = timestamp(event["received_at"])
        revision = {
            **provenance, "event_id": event_id, "meter_id": event["meter_id"],
            "interval_start": utc_text(interval), "received_at": event["received_at"],
            "available_at": batch["available_at"], "kwh": float(event["kwh"]), "revision": event["revision"],
        }
        key = reading_key(revision)
        version = revision_key(revision)
        existing = by_revision.get(version)
        if existing is not None:
            if existing["kwh"] == revision["kwh"]:
                duplicates += 1
            else:
                conflicts += 1
                rejected.append({**provenance, "event_id": event_id, "reason": "revision_conflict"})
            continue
        if received > interval + INTERVAL + LATE_GRACE:
            late += 1
        accepted.append(revision)
        by_revision[version] = revision
        if key not in best or revision["revision"] > best[key]["revision"]:
            best[key] = revision

    changed = [row for key, row in best.items() if previous.get(key) != row]
    new = sum(reading_key(row) not in previous for row in changed)
    return {
        "seen_event_ids": new_ids,
        "accepted_revisions": accepted,
        "current_updates": changed,
        "quarantine": rejected,
        "report": {
            "batch_id": batch["batch_id"], "available_at": batch["available_at"],
            "events_received": len(raw_rows), "duplicates": duplicates,
            "rejected": len(rejected), "conflicts": conflicts,
            "new_readings": new, "corrected_readings": len(changed) - new,
            "late_readings": late, "accepted_revisions": len(accepted),
        },
    }


def parse_line(line):
    try:
        return json.loads(line)
    except (ValueError, RecursionError):
        return None
