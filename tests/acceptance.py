"""Run the hand-checkable acceptance scenario on real local Delta tables."""

import argparse
from pathlib import Path

from pyspark.sql import functions as F

from energy.pipeline import Pipeline, save_json
from energy.tables import spark_session, utc_columns

SAMPLE = Path(__file__).parent / "sample"
KEY_TIME = "2026-11-23T07:15:00.000000Z"
ANCHOR = "2026-11-23T08:00:00Z"


def snapshot(pipeline, path, *keys):
    return [row.asDict() for row in utc_columns(pipeline.table(path).orderBy(*keys)).collect()]


def daily_map(pipeline):
    return {
        (row["building_id"], str(row["local_date"])): row
        for row in snapshot(pipeline, pipeline.gold, "building_id", "local_date")
    }


def feature_at(pipeline):
    selected = pipeline.table(pipeline.features).where(
        (F.col("meter_id") == "M01") & (F.col("prediction_at") == F.to_timestamp(F.lit(ANCHOR)))
    )
    return utc_columns(selected).first().asDict()


def indicators(row):
    return {field: row[field] for field in ("total_kwh", "accepted_intervals", "coverage_pct", "spike_intervals")}


def run(spark, work):
    if work.exists():
        raise FileExistsError(f"Choose a fresh acceptance directory: {work}")
    evidence = {}
    sample = Pipeline(spark, SAMPLE, work / "resumed")
    sample.run(limit=1)
    feature_before = sample.build_features()
    assert feature_before.count() == 96
    original_feature = feature_at(sample)
    assert (original_feature["last_known_kwh"], original_feature["four_interval_avg_kwh"],
            original_feature["four_interval_readings"], original_feature["is_operating_hours"]) == (12, 11, 2, True)
    first = daily_map(sample)
    first_day = ("B01", "2026-11-23")
    arrival_day = ("B01", "2026-11-24")
    other_building = ("B02", "2026-11-23")
    assert indicators(first[first_day]) == dict(total_kwh=22, accepted_intervals=2, coverage_pct=2.0833, spike_intervals=0)
    assert first[arrival_day]["total_kwh"] is None and first[arrival_day]["coverage_status"] == "no_readings"

    # A new object uses only persisted tables and the checkpoint to resume.
    resumed = Pipeline(spark, SAMPLE, work / "resumed")
    resumed.run(limit=2)
    corrected = daily_map(resumed)
    assert indicators(corrected[first_day]) == dict(total_kwh=26, accepted_intervals=2, coverage_pct=2.0833, spike_intervals=0)
    assert first[other_building] == corrected[other_building]
    evidence["correction"] = {
        "status": "PASS", "before_batch_002": indicators(first[first_day]), "after_batch_002": indicators(corrected[first_day]),
        "unaffected_building_before_and_after": indicators(corrected[other_building]),
    }

    resumed.run()
    final = daily_map(resumed)
    current = snapshot(resumed, resumed.current, "meter_id", "interval_start")
    revision = next(row for row in current if row["interval_start"] == KEY_TIME and row["meter_id"] == "M01")
    assert (revision["revision"], revision["kwh"]) == (3, 16)
    assert indicators(final[first_day]) == dict(total_kwh=50, accepted_intervals=3, coverage_pct=3.125, spike_intervals=1)
    assert final[arrival_day] == first[arrival_day]
    assert final[other_building] == first[other_building]
    evidence["correction"]["revision_after_older_and_conflicting_records"] = revision
    assert len([row for row in current if row["meter_id"] == "M01"]) == 3
    evidence["late_arrival"] = {
        "status": "PASS", "original_day_before": indicators(corrected[first_day]),
        "original_day_after": indicators(final[first_day]), "arrival_day_after": indicators(final[arrival_day]),
    }

    quarantine = snapshot(resumed, resumed.quarantine, "batch_id", "source_line")
    negative = next(row for row in quarantine if row["event_id"] == "reference-negative")
    assert negative["reason"] == "negative_kwh"
    assert {row["reason"] for row in quarantine} == {"negative_kwh", "revision_conflict"}
    assert not any(row["event_id"] == negative["event_id"] for row in current)
    evidence["invalid_record"] = {"status": "PASS", "quarantine": negative, "original_day": indicators(corrected[first_day])}
    evidence["four_interval_reference"] = {
        "status": "PASS",
        "total_kwh": final[first_day]["total_kwh"],
        "coverage_pct": 100 * final[first_day]["accepted_intervals"] / 4,
        "spike_intervals": final[first_day]["spike_intervals"],
        "quarantined_reference_records": sum(row["event_id"].startswith("reference") for row in quarantine),
    }

    resumed.build_features()
    rebuilt_feature = feature_at(resumed)
    assert rebuilt_feature == original_feature
    evidence["no_future_leakage"] = {"status": "PASS", "before": original_feature, "after": rebuilt_feature}

    # Re-delivered event ID was preserved in Bronze and ignored by Silver. The
    # completed batch itself is skipped when the source manifest is rerun.
    reports = resumed.reports()
    assert reports[1]["duplicates"] == 1
    assert len(resumed.bronze_path("batch-002").read_text().splitlines()) == reports[1]["events_received"]
    assert resumed.run() == [batch["batch_id"] for batch in resumed.batches]
    # Reapply a saved plan as if the process stopped before writing its checkpoint.
    resumed.process_batch(resumed.batches[-1], resumed.completed()[:-1])
    assert daily_map(resumed) == final
    assert snapshot(resumed, resumed.current, "meter_id", "interval_start") == current
    assert resumed.reports() == reports
    evidence["replay"] = {
        "status": "PASS", "completed_batches": resumed.completed(), "new_logical_readings": 0,
        "total_before_and_after": final[first_day]["total_kwh"],
        "spike_intervals_before_and_after": final[first_day]["spike_intervals"], "duplicate_in_batch_002": reports[1]["duplicates"], "reapplied_batch_003_plan": True,
    }

    full = Pipeline(spark, SAMPLE, work / "full")
    full.run()
    full.build_features()
    assert daily_map(full) == final
    for path_name, keys in (
        ("current", ("meter_id", "interval_start")), ("revisions", ("meter_id", "interval_start", "revision")),
        ("quarantine", ("batch_id", "source_line")), ("features", ("meter_id", "prediction_at")),
    ):
        assert snapshot(full, getattr(full, path_name), *keys) == snapshot(resumed, getattr(resumed, path_name), *keys)
    assert full.reports() == reports
    evidence["resume"] = {
        "status": "PASS", "resumed_after": "batch-001", "completed_batches": resumed.completed(),
        "matching_outputs": ["Silver current", "Silver history", "quarantine", "Gold daily", "features", "batch reports"],
    }
    evidence["batch_reports"] = reports
    return evidence


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    args = parser.parse_args()
    session = spark_session()
    try:
        result = run(session, args.work)
        save_json(args.evidence, result)
        print("All six acceptance scenarios and the four-interval reference passed.", flush=True)
    finally:
        session.stop()
