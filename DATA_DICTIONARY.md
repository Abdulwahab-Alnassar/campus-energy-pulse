# Data dictionary

## Input and Bronze

| Table and grain | Fields |
| --- | --- |
| Meter JSONL · one message per line | `event_id` is the provider's message ID. `meter_id` identifies the meter. `interval_start` and `received_at` are offset-aware timestamps. `kwh` is energy consumed in 15 minutes. `revision` is a positive integer for that reading. |
| Registry CSV · `meter_id` | `building_id` is unique in this one-meter-per-building simulation. `building_type` labels it. `high_kwh_threshold` is the strict spike threshold in kWh per interval. |
| Schedule CSV · `building_id` + `weekday` | `weekday` is 0 for Monday through 6 for Sunday. `open_local` is inclusive and `close_local` exclusive. Empty fields mean closed. Hours are in Asia/Riyadh and stay within one day. |
| Batch manifest | `start_date` and `days` define the local observation range. Each batch supplies `batch_id`, input `file` and a strictly increasing UTC `available_at` for the simulation. |
| Bronze · `batch_id` + `source_line` | `event_source` is the input filename. `source_line` is one-based. `received_at` copies the source timestamp when present. `available_at` is the batch clock. `raw_payload` preserves the original JSONL line content. |

## Silver and batch quality

| Table and grain | Fields |
| --- | --- |
| Current readings · `meter_id` + `interval_start` | `kwh`, `revision`, `received_at` in UTC, `available_at` in UTC, and provenance `event_id`, `batch_id`, `source_line`. |
| Reading revisions · `meter_id` + `interval_start` + `revision` | Same columns as current, with the first availability of each distinct valid revision. A lower revision can exist in history without changing current. |
| Quarantine · `batch_id` + `source_line` | `event_id` when present and `reason`, such as `negative_kwh`, `unknown_meter`, `unaligned_interval` or `revision_conflict`. |
| Batch report · `batch_id` | `available_at` is the batch clock. `events_received` counts raw lines. `duplicates` counts redeliveries and redundant equal-value revisions. `rejected` counts quarantined lines and includes `conflicts`. `accepted_revisions` counts distinct valid revisions accepted into history. `late_readings` counts accepted revisions received more than 15 minutes after the end of their interval. `new_readings` and `corrected_readings` count logical keys inserted or updated in current, once per key per batch. |

## Gold and features

| Table and grain | Fields |
| --- | --- |
| `building_energy_daily` · `building_id` + `local_date` | `building_type`, `total_kwh` of current valid readings or null, `spike_intervals`, `accepted_intervals`, `expected_intervals` (96), `coverage_pct` (0–100), `is_partial` and `coverage_status` (complete, partial, or no_readings). |
| `energy_features` · `meter_id` + `prediction_at` | `building_id`, `last_known_kwh` and `last_known_interval_start` (nullable), `four_interval_avg_kwh` (nullable), `four_interval_readings` (0–4), `is_operating_hours`. Both time fields are UTC in the table. |

Gold follows the latest valid revision each time a relevant batch is processed. For features, both interval end and revision availability must be at or before `prediction_at`. An empty window has a null average and count zero. The last-known value may come from an interval earlier than the four-interval window.
