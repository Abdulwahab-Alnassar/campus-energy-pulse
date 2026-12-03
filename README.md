# Campus Energy Pulse | نبض الحرم

A PySpark and Delta Lake pipeline that turns simulated campus electricity readings into daily building reports and point-in-time features for next-hour forecasting.

**Abdulwahab Alnassar** · SDAIA Academy · Modern Data Engineering for AI Systems

[![Run in Google Colab](https://colab.research.google.com/assets/colab-badge.svg)](#run-in-colab)

[Executed notebook](Campus_Energy_Pulse.ipynb) · [Run instructions](#run-the-project) · [Acceptance results](evidence/acceptance.json) · [الشرح بالعربي](LEARNING_AR.md)

![Campus Energy Pulse dashboard showing the run totals and daily energy and meter coverage for the Library and Administration buildings](evidence/daily_coverage.png)

The Administration building had zero coverage on 27 November, so its energy series has a gap that day. Below 100% coverage, the daily total reflects only the readings that arrived and passed validation. [Daily report](evidence/building_energy_daily.json)

## Project overview

The fictional facilities team needs to see which buildings use the most electricity, where consumption spiked, and how complete the readings were. The pipeline combines simulated meter events, a building registry, and operating schedules. The demo covers **three buildings, one meter per building, and seven days**. Each reading measures kWh consumed during one 15-minute interval.

## Key results

### Correction and late arrival

The final demo batch corrected one Library reading and supplied one missing interval for 23 November in Riyadh. The notebook compares the two Delta versions of the daily report.

| Library daily report | Before batch 004 | After batch 004 |
| --- | ---: | ---: |
| Recorded energy | 1,174.579 kWh | 1,219.331 kWh |
| Accepted intervals | 93 of 96 | 94 of 96 |
| Spike intervals | 20 | 22 |

One spike traces from the Gold daily report to a **36 kWh** Library reading in Silver, then to line 1 of Bronze batch 004. The separate reference test isolates the effect of the correction. [Spike trace](evidence/trace.json) · [Batch reports](evidence/batch_reports.json)

### Features for forecasting

The demo produced **504 hourly feature rows**, keyed by meter and prediction time. Each row includes the last known reading, the average and count of available readings across the previous four intervals, and the operating-hours flag from the schedule. Both the interval end and the revision's batch availability must be at or before the prediction time. [Feature sample](evidence/energy_features_sample.json)

### Acceptance tests

| Scenario | Verified result |
| --- | --- |
| Replay the same batch | Zero additional readings. The 50 kWh total and one spike remained the same. |
| Resume from a checkpoint | Resuming after batch 001 matched a fresh run across Silver, Gold, features, quarantine, and batch reports. |
| Correct a reading | The target building went from 22 to 26 kWh. The other building stayed at 5 kWh. Older and conflicting revisions left the accepted 16 kWh reading intact. |
| Handle a late arrival | The original day's coverage went from 2/96 to 3/96. The arrival day still had zero accepted readings. |
| Quarantine an invalid reading | The −4 kWh reading was flagged as `negative_kwh` and excluded from the total and coverage. |
| Prevent future leakage | The entire 11:00 Riyadh feature row stayed the same after the correction and late arrival, including its 11 kWh average. |

The guide's four-interval example produced **50 kWh, 75% window coverage, one spike, and one quarantined record**. The same three accepted intervals give **3.125%** coverage across a full 96-interval day. [Recorded acceptance results](evidence/acceptance.json) · [Demo quarantine](evidence/quarantine_sample.json)

## Technical pipeline

```mermaid
flowchart TD
    E["JSONL meter events"] --> B["Bronze raw events"]
    R["Meter registry"] --> S["Silver validation and revisions"]
    B --> S
    S --> C["Silver current readings"]
    S --> Q["Quarantine and batch reports"]
    S --> F["Point-in-time features"]
    H["Operating schedules"] --> F
    C --> G["Gold daily indicators"]
```

- **Bronze** records the original payload, source line, batch ID, and receive time. A checkpoint records completed batches after the results have been saved.
- **Silver** applies Delta merges on `meter_id + interval_start`. It keeps the highest valid revision, tracks when each revision became available, and quarantines conflicting values at the same revision.
- **Gold** updates the affected building and local day. Each day expects 96 quarter-hour readings, including outside operating hours. A spike exceeds the building-specific kWh threshold.
- **Time and scope** · Seed 214 reproduces the demo. The 15-minute cadence matches the meters. Spark stores and compares times in UTC. Daily reports and schedules use `Asia/Riyadh`. The project covers simulated data and feature preparation. Model training and deployment are outside the project scope.

## Repository structure

| Path | Contents |
| --- | --- |
| [Campus_Energy_Pulse.ipynb](Campus_Energy_Pulse.ipynb) | Main notebook with captured outputs, the dashboard, and Delta-version comparison. |
| [energy/](energy/) | Data generator, batch runner, validation rules, and Spark table logic. |
| [tests/](tests/) | Python rule tests, acceptance runner, and a small hand-checkable fixture. |
| [evidence/](evidence/) | Main outputs, acceptance results, dashboard, and Gold-to-Bronze trace. |
| [DATA_DICTIONARY.md](DATA_DICTIONARY.md) | Table fields, units, keys, and counting rules. |
| [requirements.txt](requirements.txt) | Pinned project dependencies. |

## Run the project

### Run locally

Use Python 3.12 and Java 17 or 21 on Linux, macOS, or WSL. The first Spark run downloads the pinned Delta Lake JARs from Maven Central.

```bash
git clone https://github.com/Abdulwahab-Alnassar/campus-energy-pulse.git
cd campus-energy-pulse
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt notebook==7.4.7
jupyter notebook Campus_Energy_Pulse.ipynb
```

Run the notebook from top to bottom. It generates the input, processes four batches, builds the reports and features, and saves outputs under `work/notebook-evidence/`. A run with the same inputs uses the saved checkpoint.

### Run in Colab

With access to this private repository, use **Code → Download ZIP**. Extract a copy locally and open `Campus_Energy_Pulse.ipynb` in Colab. Upload the original `campus-energy-pulse-main.zip` to the Colab session using the Files panel, then run this setup cell before the notebook cells.

```python
!unzip -oq /content/campus-energy-pulse-main.zip -d /content
%cd /content/campus-energy-pulse-main
%pip install -q -r requirements.txt
!java -version
```

Use a runtime with Python 3.12 and Java 17 or 21. If needed, install Java 17 and set `JAVA_HOME` before starting Spark.

### Verify the acceptance results

Run from the repository root with the same dependencies. Use a fresh acceptance output directory for each run.

```bash
python -m unittest tests.test_rules -v
python -m tests.acceptance --work work/acceptance-run --evidence work/acceptance.json
```

## Training-program attribution

**Modern Data Engineering for AI Systems (SDA-DSC-214)** · SDAIA Academy · Campus Energy Pulse challenge.

The recorded outputs were verified against commit [`e79719e`](https://github.com/Abdulwahab-Alnassar/campus-energy-pulse/commit/e79719eea0b15ae7dc3835c92b6e0979525f078c).

**AI assistance** · ChatGPT assisted with implementation, documentation, and verification, including running the Python rule tests, acceptance scenarios, and demo notebook. The Arabic walkthrough shows how to inspect and rerun the reference case.
