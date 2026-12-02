# Campus Energy Pulse | نبض الحرم

**Project owner** · Abdulwahab Alnassar  
**Course** · SDAIA Academy, Modern Data Engineering for AI Systems (SDA-DSC-214)

Campus operations need to see when buildings use more electricity than expected and whether each day's total is based on enough readings. This project simulates a week of quarter-hour kWh readings from three fictional buildings, then turns the incoming messages into auditable daily indicators and point-in-time features for next-hour predictions.

## Run the project

Use Python 3.12 and Java 17 or 21 on Linux, macOS, or WSL. The first Spark startup downloads the pinned Delta Lake JARs from Maven Central.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
jupyter notebook Campus_Energy_Pulse.ipynb
```

Run the notebook from top to bottom. It generates the demo, processes its four batches, compares buildings, builds features, and exports evidence under `work/notebook-evidence/`. A second run against the same files resumes from the checkpoint. Use a fresh directory when changing the source data.

The command-line flow does the same pipeline work without a notebook. Run it from the repository root.

```bash
python -m energy.generate work/demo-source
python -m energy.pipeline work/demo-source work/demo-run
python -m unittest tests.test_rules -v
python -m tests.acceptance --work work/acceptance-run --evidence work/acceptance.json
```

Use a new `--work` path on each acceptance run. Those tests process a small known fixture on real Delta tables and assert the results.

## Architecture

```mermaid
flowchart TD
    E["Simulated meter events (JSONL)"] --> B["Bronze raw batches"]
    R["Registry and schedule (CSV)"] --> S["Silver validation and revision history"]
    B --> S
    S --> Q["Quarantine"]
    S --> C["Silver current readings"]
    C --> G["Gold daily indicators"]
    S --> F["Point-in-time energy features"]
    R --> G
    R --> F
    S --> M["Batch reports and checkpoint"]
```

| Stage | Decision |
| --- | --- |
| Sources | One meter per building, one interval every 15 minutes. Each kWh value is energy used in that interval. Seed 214 gives reproducible demo input. |
| Bronze | Preserve each original JSONL payload with batch ID, file and line, source receive time and simulated availability. That includes redeliveries and rejected records. |
| Silver | Deduplicate by event ID. A second event with the same meter, interval, revision and kWh is redundant. A different kWh at the same revision goes to quarantine. Delta merges keep the highest valid revision in the current table and save each distinct valid revision once in the history. |
| Gold | Aggregate by the local date of the interval. The affected building-day updates after a correction or late arrival. A spike is strictly greater than the building's threshold. |
| Features | For each hourly prediction, select the highest revision available by that cutoff for each completed interval. Compute last known kWh, the mean of the available readings in the previous four intervals, the window count, and the operating-hours flag. |
| Recovery | A saved plan makes table writes retryable. The runner marks the checkpoint only after Bronze, Silver, Gold, quarantine, and the batch report have been saved. A single writer runs against each output directory. The separately rebuilt feature table reads revision history. |

Timestamps in Spark use UTC. Gold dates and schedules use `Asia/Riyadh`, with Monday = 0 and empty open and close times for Friday and Saturday. Metering runs 24 hours a day, including closed days, so every building-day expects 96 readings. The four-interval acceptance example has its own denominator of four. An empty day has a null total. A valid zero reading contributes zero and increases coverage. A day with less than 100% coverage is marked partial.

The replay clock is the successful availability time assigned to a simulated batch. Source receive time can be earlier. Larger demo batches therefore produce historical feature windows with gaps, which the `four_interval_readings` field exposes. The simulator keeps reference data fixed for each run. The implementation is scoped to a small, single-writer dataset and stores simulated data only.

## Evidence and review

The evidence was generated from source commit [`bbf3618`](https://github.com/Abdulwahab-Alnassar/campus-energy-pulse/commit/bbf36181d563f962e1a676644df3d79e875e6fec). The demo processed 1,877 messages into 1,873 current valid readings, 21 building-day rows, and 504 feature rows. Two demo messages went to quarantine.

- [Acceptance results](evidence/acceptance.json) show the six passing scenarios and the four-interval reference result.
- [Daily report](evidence/building_energy_daily.json) and [coverage chart](evidence/daily_coverage.png) show the simulated week's actual outputs.
- [Batch reports](evidence/batch_reports.json), [feature sample](evidence/energy_features_sample.json), [quarantine sample](evidence/quarantine_sample.json), and [spike trace](evidence/trace.json) show how the indicators were produced.
- [Field dictionary](DATA_DICTIONARY.md) covers the tables, counts and keys.
- [شرح المشروع خطوة بخطوة](LEARNING_AR.md) walks through one reading, including the change to the daily total and the unchanged historical feature.

The week and acceptance outputs under `evidence/` are small samples. The simulated stream, full Delta tables and temporary outputs stay under `work/`. The notebook's batch report, Gold row and trace show the source of a spike. This project covers data preparation and leaves model training, real Kafka, and cloud deployment outside its scope.

**AI assistance** · ChatGPT helped scaffold the Python pipeline, notebook, documentation and acceptance tests, and ran them in a local Spark environment. The included walkthrough and tests support the project owner's own review and rerun.
