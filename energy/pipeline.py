"""Run the simulated stream, checkpoint completed batches and trace daily metrics."""

import argparse
import fcntl
import hashlib
import json
import os
from datetime import date, timedelta
from pathlib import Path

from pyspark.sql import functions as F

from energy.generate import RIYADH, utc_text
from energy.rules import classify, parse_line, timestamp
from energy.tables import (
    DAY_KEY, QUARANTINE_SCHEMA, READING_KEY, REGISTRY_SCHEMA, REVISION_KEY, SCHEDULE_SCHEMA,
    daily_grid, daily_report, energy_features, exists, local_date, prediction_grid,
    previous_revisions, read_delta, reading_frame, spark_session, upsert, utc_columns,
)


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def save_text(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(text, encoding="utf-8")
    os.replace(temporary, path)


def save_json(path, value):
    save_text(path, json.dumps(value, default=str, indent=2) + "\n")


def fingerprint(source, batches):
    names = ["manifest.json", "meter_registry.csv", "building_schedule.csv"]
    names.extend(batch["file"] for batch in batches)
    return {name: hashlib.sha256((source / name).read_bytes()).hexdigest() for name in names}


class Pipeline:
    def __init__(self, spark, source, output):
        self.spark = spark
        self.source, self.output = Path(source).resolve(), Path(output).resolve()
        manifest = read_json(self.source / "manifest.json")
        self.start = date.fromisoformat(manifest["start_date"])
        self.days = manifest["days"]
        self.end = self.start + timedelta(days=self.days)
        self.batches = manifest["batches"]
        batch_ids = [batch["batch_id"] for batch in self.batches]
        clocks = [timestamp(batch["available_at"]) for batch in self.batches]
        if not self.batches or self.days < 1 or len(set(batch_ids)) != len(batch_ids):
            raise ValueError("manifest requires observation days and unique batch IDs")
        if any(left >= right for left, right in zip(clocks, clocks[1:])):
            raise ValueError("batch availability must increase strictly")
        self.checkpoint = self.output / "control" / "checkpoint.json"
        self.revisions = self.output / "silver" / "reading_revisions"
        self.current = self.output / "silver" / "current_readings"
        self.quarantine = self.output / "silver" / "quarantine"
        self.gold = self.output / "gold" / "building_energy_daily"
        self.features = self.output / "features" / "energy_features"
        self.registry = self.load_reference("meter_registry.csv", REGISTRY_SCHEMA)
        self.schedule = self.load_reference("building_schedule.csv", SCHEDULE_SCHEMA)
        self.meters = {row.meter_id: row.building_id for row in self.registry.collect()}

    def load_reference(self, filename, schema):
        return self.spark.read.csv(str(self.source / filename), header=True, schema=schema)

    def completed(self):
        return read_json(self.checkpoint)["completed_batches"] if self.checkpoint.exists() else []

    def table(self, path):
        return read_delta(self.spark, path)

    def reports(self):
        return [read_json(self.report_path(batch_id)) for batch_id in self.completed()]

    def report_path(self, batch_id):
        return self.output / "quality" / f"{batch_id}.json"

    def plan_path(self, batch_id):
        return self.output / "control" / "plans" / f"{batch_id}.json"

    def bronze_path(self, batch_id):
        return self.output / "bronze" / f"{batch_id}.jsonl"

    def run(self, limit=None):
        """Process an ordered prefix of batches. Limit is the total prefix length."""
        self.checkpoint.parent.mkdir(parents=True, exist_ok=True)
        with (self.checkpoint.parent / "writer.lock").open("w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            signature = fingerprint(self.source, self.batches)
            source_record = self.checkpoint.parent / "source.json"
            if source_record.exists() and read_json(source_record) != signature:
                raise ValueError("source changed; use a new output directory")
            save_json(source_record, signature)
            completed = self.completed()
            for batch in self.batches[:limit]:
                batch_id = batch["batch_id"]
                if batch_id in completed:
                    continue
                self.process_batch(batch, completed)
                completed.append(batch_id)
                save_json(self.checkpoint, {"completed_batches": completed})
                print(f"Completed {batch_id}", flush=True)
            return completed

    def process_batch(self, batch, completed):
        batch_id = batch["batch_id"]
        plan_path = self.plan_path(batch_id)
        if plan_path.exists():
            plan = read_json(plan_path)
        else:
            plan = self.build_plan(batch, completed)
            save_json(plan_path, plan)

        for path, field, keys, update, condition in (
            (self.revisions, "accepted_revisions", REVISION_KEY, False, None),
            (self.current, "current_updates", READING_KEY, True, "source.revision > target.revision"),
        ):
            if plan[field] or not exists(path):
                upsert(self.spark, path, reading_frame(self.spark, plan[field]), keys, update=update, update_condition=condition)
        if plan["quarantine"] or not exists(self.quarantine):
            quarantined = self.spark.createDataFrame(plan["quarantine"], QUARANTINE_SCHEMA)
            upsert(self.spark, self.quarantine, quarantined, ("batch_id", "source_line"))
        self.refresh_gold(plan["current_updates"])
        save_json(self.report_path(batch_id), plan["report"])

    def build_plan(self, batch, completed):
        source = self.source / batch["file"]
        rows = []
        with source.open(encoding="utf-8", newline="") as inputs:
            for line_number, line in enumerate(inputs, start=1):
                payload = line.removesuffix("\n").removesuffix("\r")
                event = parse_line(payload)
                rows.append({
                    "batch_id": batch["batch_id"], "event_source": source.name,
                    "source_line": line_number, "available_at": batch["available_at"],
                    "received_at": event.get("received_at") if isinstance(event, dict) else None,
                    "raw_payload": payload, "event": event,
                })
        raw_output = (
            json.dumps({name: value for name, value in row.items() if name != "event"}) + "\n"
            for row in rows
        )
        save_text(self.bronze_path(batch["batch_id"]), "".join(raw_output))
        seen_ids = {
            identifier
            for batch_id in completed
            for identifier in read_json(self.plan_path(batch_id))["seen_event_ids"]
        }
        keys = set()
        for row in rows:
            event = row["event"]
            if not isinstance(event, dict) or not isinstance(event.get("meter_id"), str):
                continue
            try:
                keys.add((event["meter_id"], utc_text(timestamp(event.get("interval_start")))))
            except ValueError:
                continue
        prior = previous_revisions(self.spark, self.revisions, keys)
        return classify(rows, prior, seen_ids, self.meters, self.start, self.end, batch)

    def refresh_gold(self, updates):
        grid = daily_grid(self.spark, self.registry, self.start, self.days)
        if exists(self.gold):
            affected = {
                (self.meters[row["meter_id"]], timestamp(row["interval_start"]).astimezone(RIYADH).date())
                for row in updates
            }
            if not affected:
                return
            days = self.spark.createDataFrame(sorted(affected), "building_id string, local_date date")
            grid = grid.join(F.broadcast(days), list(DAY_KEY), "inner")
        incoming = daily_report(self.table(self.current), self.registry, grid)
        upsert(self.spark, self.gold, incoming, DAY_KEY, update=True)

    def build_features(self):
        if not self.completed():
            raise ValueError("process at least one batch before building features")
        result = energy_features(
            self.table(self.revisions), self.registry, self.schedule,
            prediction_grid(self.spark, self.start, self.days),
        )
        result.write.format("delta").mode("overwrite").save(str(self.features))
        return self.table(self.features)

    def trace_spike(self, building_id, day):
        summary = self.table(self.gold).where(
            (F.col("building_id") == building_id) & (F.col("local_date") == F.lit(day))
        ).first()
        contributors = self.table(self.current).join(self.registry, "meter_id").where(
            (F.col("building_id") == building_id) & (local_date("interval_start") == F.lit(day))
            & (F.col("kwh") > F.col("high_kwh_threshold"))
        )
        reading = utc_columns(contributors.orderBy(F.desc("kwh"), "interval_start")).first()
        if summary is None or reading is None:
            raise ValueError("choose a building-day with a spike")
        with self.bronze_path(reading.batch_id).open(encoding="utf-8") as stored:
            raw = next(row for row in map(json.loads, stored) if row["source_line"] == reading.source_line)
        return {"gold": summary.asDict(), "silver": reading.asDict(), "bronze": raw}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--limit", type=int)
    args = parser.parse_args()
    spark = spark_session()
    try:
        pipeline = Pipeline(spark, args.source, args.output)
        pipeline.run(args.limit)
        pipeline.build_features()
    finally:
        spark.stop()
