"""Generate repeatable fictional meter messages and batch manifests."""

import argparse
import csv
import json
import random
from bisect import bisect_right
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

RIYADH = ZoneInfo("Asia/Riyadh")
INTERVAL = timedelta(minutes=15)
START = date(2026, 11, 23)
REGISTRY = [
    ("M01", "B01", "Library", 18),
    ("M02", "B02", "Engineering Lab", 25),
    ("M03", "B03", "Administration", 12),
]
OPEN_HOURS = {"B01": (8, 21), "B02": (7, 18), "B03": (8, 16)}


def utc_text(value):
    return value.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def event(event_id, meter_id, start, received, kwh, revision=1):
    return {
        "event_id": event_id,
        "meter_id": meter_id,
        "interval_start": utc_text(start),
        "received_at": utc_text(received),
        "kwh": kwh,
        "revision": revision,
    }


def write_csv(path, columns, rows):
    with path.open("w", newline="", encoding="utf-8") as output:
        writer = csv.writer(output)
        writer.writerow(columns)
        writer.writerows(rows)


def write_sources(directory, start_date, days, registry, batches):
    directory.mkdir(parents=True, exist_ok=True)
    write_csv(directory / "meter_registry.csv", (
        "meter_id", "building_id", "building_type", "high_kwh_threshold",
    ), registry)
    schedule = []
    for _, building, _, _ in registry:
        opens, closes = OPEN_HOURS[building]
        for weekday in range(7):
            hours = ("", "") if weekday in (4, 5) else (f"{opens:02d}:00", f"{closes:02d}:00")
            schedule.append((building, weekday, *hours))
    write_csv(directory / "building_schedule.csv", (
        "building_id", "weekday", "open_local", "close_local",
    ), schedule)

    batch_list = []
    with (directory / "meter_events.jsonl").open("w", encoding="utf-8") as combined:
        for batch_id, available_at, events in batches:
            filename = f"{batch_id}.jsonl"
            payload = "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in events)
            (directory / filename).write_text(payload, encoding="utf-8")
            combined.write(payload)
            batch_list.append({
                "batch_id": batch_id, "file": filename, "available_at": utc_text(available_at),
            })
    manifest = {"start_date": str(start_date), "days": days, "batches": batch_list}
    (directory / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")


def generate_demo(directory, seed=214):
    rng = random.Random(seed)
    start = datetime.combine(START, time.min, RIYADH)
    days = 7
    groups = [[], [], []]
    # End two batches at 12:30 local so the 13:00 feature window has known readings.
    boundaries = ((2, 50), (4, 50))
    for day in range(days):
        for slot in range(96):
            interval = start + timedelta(days=day) + slot * INTERVAL
            for meter, building, _, threshold in REGISTRY:
                # Leave an entire building-day empty and a few other deliberate gaps.
                if (building == "B03" and day == 4) or (building == "B01" and day == 0 and slot == 95):
                    continue
                if rng.random() < 0.025 and (day, slot, building) != (0, 40, "B01"):
                    continue
                opens, closes = OPEN_HOURS[building]
                operating = interval.weekday() not in (4, 5) and opens <= interval.hour < closes
                base = 0.70 if operating else 0.25
                kwh = round(threshold * max(0, base + rng.uniform(-0.15, 0.55)), 3)
                arrived = interval + INTERVAL + timedelta(minutes=rng.randint(1, 6))
                batch_index = bisect_right(boundaries, (day, slot))
                groups[batch_index].append(event(f"{meter}-{day}-{slot}", meter, interval, arrived, kwh))
    original = next(row for row in groups[0] if row["event_id"] == "M01-0-40")
    groups[0].append(original.copy())
    groups[0].append(event("invalid-negative", "M03", start + INTERVAL, start + timedelta(hours=1), -4))
    later = start + timedelta(days=7, minutes=20)
    fixes = [
        event("correction-M01", "M01", start + 40 * INTERVAL, later, 36, 2),
        event("late-M01", "M01", start + 95 * INTERVAL, later + timedelta(minutes=1), 24),
        event("conflict-M01", "M01", start + 40 * INTERVAL, later + timedelta(minutes=2), 90, 2),
    ]
    batches = []
    for index, messages in enumerate([*groups, fixes], start=1):
        messages.sort(key=lambda row: row["received_at"])
        end = datetime.fromisoformat(messages[-1]["received_at"]) + timedelta(minutes=1)
        batches.append((f"batch-{index:03d}", end, messages))
    write_sources(directory, START, days, REGISTRY, batches)


def generate_sample(directory):
    start = datetime.combine(START, time(10), RIYADH)
    first_arrival = start + timedelta(minutes=35)
    midnight_later = datetime.combine(START + timedelta(days=1), time.min, RIYADH)
    first = event("reference-10", "M01", start, first_arrival, 10)
    batches = [
        ("batch-001", start + timedelta(minutes=50), [
            first,
            event("reference-12", "M01", start + INTERVAL, first_arrival, 12),
            event("other-building", "M02", start, first_arrival, 5),
        ]),
        ("batch-002", start + timedelta(hours=2), [
            first,
            event("reference-negative", "M01", start + 2 * INTERVAL, start + timedelta(hours=1), -4),
            event("reference-16", "M01", start + INTERVAL, start + timedelta(hours=1, minutes=1), 16, 3),
        ]),
        ("batch-003", midnight_later + timedelta(minutes=10), [
            event("older-revision", "M01", start + INTERVAL, midnight_later, 12, 2),
            event("conflicting-revision", "M01", start + INTERVAL, midnight_later, 40, 3),
            event("reference-late-24", "M01", start + 3 * INTERVAL, midnight_later, 24),
        ]),
    ]
    fixture_registry = [("M01", "B01", "Library", 20), REGISTRY[1]]
    write_sources(directory, START, 2, fixture_registry, batches)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--sample", action="store_true")
    options = parser.parse_args()
    (generate_sample if options.sample else generate_demo)(options.directory)
