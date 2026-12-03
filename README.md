# Campus Energy Pulse | نبض الحرم

A PySpark and Delta Lake pipeline that turns simulated campus meter readings into daily energy reports and features for next-hour forecasting. It handles duplicates, late arrivals, and corrections while keeping the source record traceable.

**Abdulwahab Alnassar** · SDAIA Academy · Modern Data Engineering for AI Systems (SDA-DSC-214)

[Notebook and outputs](Campus_Energy_Pulse.ipynb) · [Run instructions](#run-the-project) · [Acceptance results](evidence/acceptance.json) · [الشرح بالعربي](LEARNING_AR.md)

![Daily electricity use and meter coverage for the Library and Administration buildings](evidence/daily_coverage.png)

The chart shows recorded consumption alongside coverage. On 27 November the Administration building had no accepted readings, so its energy series has a gap and its coverage is 0%.

## Results

The demo covers seven days and three buildings, with one meter per building and a reading every 15 minutes.

| Output | Result |
| --- | ---: |
| Raw messages across four batches | 1,877 |
| Valid intervals in Silver | 1,873 |
| Quarantined messages | 2 |
| Daily building reports | 21 |
| Hourly feature rows | 504 |

The [spike trace](evidence/trace.json) follows a 36 kWh Library reading from the Gold daily report to Silver revision 2, then to the first line of Bronze batch 004.

## Acceptance tests

| Scenario | What the run verified |
| --- | --- |
| Batch replay | Reapplying the batch added zero logical readings and kept the total and spike count unchanged. |
| Checkpoint resume | Resuming after the first batch matched the complete run across the tables and batch reports. |
| Correction | Replacing 12 with 16 kWh raised the building total from 22 to 26 kWh. The other building stayed the same. An older or conflicting revision left the accepted value intact. |
| Late arrival | A reading received the next day raised the original day's coverage from 2/96 to 3/96. The arrival day stayed empty. |
| Invalid reading | The −4 kWh reading went to quarantine with reason `negative_kwh` and was excluded from total and coverage. |
| No future leakage | The 11:00 feature average stayed 11 kWh after the correction and late arrival. |

The guide's four-interval example finished at **50 kWh, 75% window coverage, and one spike**. Daily coverage uses 96 expected intervals, so those same three accepted readings give 3.125% coverage for the full day. [Recorded acceptance output](evidence/acceptance.json)

## Pipeline

```mermaid
flowchart TD
    E["Simulated JSONL events"] --> B["Bronze raw events"]
    R["Registry and schedule"] --> S["Silver validation and revisions"]
    B --> S
    S --> C["Silver current readings"]
    C --> G["Gold daily indicators"]
    S --> Q["Quarantine and batch reports"]
    S --> F["Point-in-time features"]
    R --> F
```

- **Bronze** preserves the original payload, source line, batch ID and receive time. The checkpoint records completed batches after their outputs are saved.
- **Silver** uses `meter_id + interval_start` as the reading key. Delta merges keep the highest valid revision and record when each revision first became available. An equal revision with a different value goes to quarantine.
- **Gold** updates the affected building and local day. A spike exceeds the building's threshold. Metering runs around the clock, so each day expects 96 readings and incomplete totals are flagged.
- **Features** use only completed intervals and revisions available by the prediction time. They include the last known kWh, the four-interval average, the number of readings in that window and the operating-hours flag.

The simulator uses seed 214 and 15-minute intervals to match the meter cadence. Spark stores timestamps in UTC. Reporting dates and published opening hours use `Asia/Riyadh`. The scope covers data preparation for forecasting with simulated data.

## Run the project

### Locally

Use Python 3.12 and Java 17 or 21 on Linux, macOS or WSL. The first Spark run downloads the pinned Delta Lake JARs from Maven Central.

```bash
git clone https://github.com/Abdulwahab-Alnassar/campus-energy-pulse.git
cd campus-energy-pulse
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt notebook==7.4.7
jupyter notebook Campus_Energy_Pulse.ipynb
```

Run the notebook from top to bottom. It generates the input, runs the four batches, builds the report and features, and saves its outputs under `work/notebook-evidence/`. A rerun with the same inputs resumes from the checkpoint.

### In Google Colab

Download the repository ZIP using **Code → Download ZIP**. Open the extracted `Campus_Energy_Pulse.ipynb` in Colab and upload `campus-energy-pulse-main.zip` to the Colab session using the Files panel. Run this setup cell first, then run the project cells in order. Use a runtime with Python 3.12 and Java 17 or 21.

```python
!unzip -oq /content/campus-energy-pulse-main.zip -d /content
%cd /content/campus-energy-pulse-main
%pip install -q -r requirements.txt
!java -version
```

If the runtime has an older Java version, install Java 17 and set `JAVA_HOME` before starting Spark.

### Re-run the tests

From the repository root in the same Python environment, use a fresh acceptance work directory for each run.

```bash
python -m unittest tests.test_rules -v
python -m tests.acceptance --work work/acceptance-run --evidence work/acceptance.json
```

For a command-line demo, run `python -m energy.generate work/demo-source` followed by `python -m energy.pipeline work/demo-source work/demo-run`.

## Files and evidence

| File or folder | Contents |
| --- | --- |
| [`energy/`](energy/) | Data generator, batch runner, validation rules and Spark table logic. |
| [`tests/`](tests/) | Python rule tests, six acceptance scenarios and the small reference fixture. |
| [`evidence/`](evidence/) | [Batch reports](evidence/batch_reports.json), [daily report](evidence/building_energy_daily.json), [feature sample](evidence/energy_features_sample.json), [quarantine sample](evidence/quarantine_sample.json) and [spike trace](evidence/trace.json). |
| [Data dictionary](DATA_DICTIONARY.md) | Fields, units, counting rules and table keys. |

The recorded evidence was produced from source commit [`f827b57`](https://github.com/Abdulwahab-Alnassar/campus-energy-pulse/commit/f827b5796dc158752a38c9337c80ab169187584a). Generated data and full Delta tables stay under `work/`.

**AI assistance** · ChatGPT assisted with the implementation, documentation and tests, and executed the verification runs. The Arabic walkthrough explains how to inspect and rerun the reference case.
