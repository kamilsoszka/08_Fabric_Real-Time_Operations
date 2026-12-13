# 08_Fabric_Real-Time_Operations
 
![Microsoft Fabric](https://img.shields.io/badge/Microsoft%20Fabric-Real--Time%20Intelligence-0078D4?style=flat-square)
![Eventhouse](https://img.shields.io/badge/Eventhouse-KQL%20Database-2B579A?style=flat-square)
![Python](https://img.shields.io/badge/Python-azure--eventhub%20%7C%20pytest-3776AB?style=flat-square)
[![CI](https://github.com/kamilsoszka/08_Fabric_Real-Time_Operations/actions/workflows/ci.yml/badge.svg)](https://github.com/kamilsoszka/08_Fabric_Real-Time_Operations/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-green?style=flat-square)](LICENSE)
 
> End-to-end streaming pipeline on **Microsoft Fabric Real-Time Intelligence**: Python producer → Eventstream → Eventhouse (KQL) → Queryset / Real-Time Dashboard / Activator, with CI validation of the telemetry contract in GitHub Actions.
 
## TL;DR
 
Industrial telemetry pipelines built on batch Lakehouse architectures leave minutes-to-hours of blind spots between sensor emission and anomaly detection. **08_Fabric_Real-Time_Operations** closes that gap with a streaming ingestion, risk-classification and alerting pipeline.
 
A Python telemetry generator (`Notebook_1`) emits 11-column equipment events over the Event Hubs protocol into a Fabric Eventstream (`es_ops_test`), which routes them directly into the `operations_events` table of an Eventhouse KQL database (`eh_real_time_operations`). From there the data fans out to:
 
- **KQL Queryset**: ad-hoc diagnostics,
- **Real-Time Dashboard**: live operational monitoring,
- **Activator**: automated threshold alerting.
 
Code quality and contract adherence are enforced outside Fabric by a GitHub Actions pipeline (`.github/workflows/ci.yml`) running `pytest` (`test_data_quality.py`) on every push to `main`.
 
## Table of Contents
 
- [Business Scenario](#business-scenario)
- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Key Engineering Decisions](#key-engineering-decisions)
- [Project Evidence](#project-evidence)
- [CI/CD & Testing](#cicd--testing)
- [Validation Results](#validation-results)
- [Known Limitations](#known-limitations)
- [How to Reproduce](#how-to-reproduce)
- [License](#license)
 
## Business Scenario
 
Manufacturing and industrial facilities rely on continuous telemetry (temperature, vibration, pressure, energy consumption) to detect mechanical degradation before failure. Thermal runaway or bearing failure develops in seconds or minutes, not hours.
 
Batch ETL (e.g. scheduled Spark jobs landing Parquet/Delta every 15–60 minutes) is structurally unsuited for operational alerting: by the time a batch dashboard refreshes, an asset may already have tripped offline.
 
This project addresses the need for:
 
- **Low-latency ingestion and visibility** across facilities and equipment assets.
- **Deterministic risk classification** at the source: events at `temperature_c >= 85.0` °C are labeled `severity = High` and `status = Critical`; vibration (`vibration_mm_s`, 8.0 mm/s reference threshold) is monitored in KQL diagnostics.
- **Automated incident notification** decoupled from manual dashboard polling, while keeping full raw telemetry for post-incident root-cause analysis.
 
## Architecture
 
### End-to-End Data Flow
 
```text
Notebook_1 (Telemetry Generator, Python + azure-eventhub SDK)
        |
        | AMQP / Event Hubs protocol (SAS key)
        v
Eventstream (es_ops_test): Custom App source (telemetry_source) -> stream (es_ops_test-stream) -> Eventhouse sink
        |
        | Direct streaming ingestion
        v
Eventhouse (eh_real_time_operations): KQL table operations_events
        |
        +---> KQL Queryset (ad-hoc)
        +---> Real-Time Dashboard (>= 85 °C)
        +---> Activator alert rule (> 85 °C)
```
 
### Data Contract (`operations_events`)
 
Every event strictly follows an 11-column schema:
 
| Column | KQL Type | Nullable | Description |
|---|---|---|---|
| `event_id` | `string` | No | Unique event key in the form `<equipment_id>-<epoch_ms>` (e.g. `EQ-004-1796663109897`) |
| `event_time` | `datetime` | No | UTC timestamp of event generation |
| `facility_id` | `string` | No | Physical plant or site identifier |
| `equipment_id` | `string` | No | Monitored asset identifier |
| `event_type` | `string` | No | `Telemetry` (normal) or `Anomaly` (injected temperature spike) |
| `severity` | `string` | No | `Low` (< 75 °C), `Medium` (>= 75 °C), `High` (>= 85 °C) |
| `temperature_c` | `real` | No | Equipment temperature, °C |
| `vibration_mm_s` | `real` | No | Vibration velocity, mm/s |
| `pressure_bar` | `real` | No | Operating pressure, bar |
| `energy_kw` | `real` | No | Electrical power consumption, kW |
| `status` | `string` | No | `Running` (< 75 °C), `Warning` (>= 75 °C), `Critical` (>= 85 °C) |
 
### Telemetry Generation (`Notebook_1`)
 
The producer simulates equipment events with the following rules:
 
- **Base temperature**: uniform 60–80 °C; **10 % of events are anomalies** (`event_type = Anomaly`) adding 10–25 °C.
- **Classification** is derived from temperature only: `>= 85` → `severity High` / `status Critical`, `>= 75` → `Medium` / `Warning`, otherwise `Low` / `Running`.
- **Other sensors** are independent random values: vibration 1.5–10.5 mm/s, pressure 2.0–6.0 bar, energy 10–60 kW.
- **Facilities**: `FAC-01`, `FAC-02`, `FAC-03`; one event per equipment asset per cycle.
 
## Tech Stack
 
| Layer | Component |
|---|---|
| Producer | Python, `azure-eventhub` SDK, Fabric Notebook (`Notebook_1`) |
| Ingestion | Fabric Eventstream (`es_ops_test`), Custom App source |
| Hot-path store | Eventhouse / KQL database (`eh_real_time_operations`) |
| Consumption | KQL Queryset, Real-Time Dashboard |
| Alerting | Fabric Activator |
| Quality & CI | `pytest`, GitHub Actions, Fabric Git integration |
 
## Key Engineering Decisions
 
### Eventhouse (KQL) vs. Lakehouse (Delta/Spark)
 
Eventhouse was chosen for the hot-path store. A Lakehouse remains optimal for batch transformations, historical joins and ML feature stores, but adds friction for high-frequency, append-only telemetry:
 
| Dimension | Eventhouse (KQL): **selected** | Lakehouse (Delta/Spark): rejected for hot path |
|---|---|---|
| **Ingestion latency** | Streaming ingestion straight from Eventstream, data queryable almost immediately. | Structured Streaming adds micro-batch scheduling, checkpoint I/O and driver startup latency. |
| **Small-file compaction** | Handled by the Kusto engine (shard merging, extent sealing); no tuning. | Streaming creates many small Parquet files; needs scheduled `OPTIMIZE` and `VACUUM`. |
| **Concurrency & caching** | Hot cache (SSD/RAM) and indexes serve dashboard polling and Activator evaluations predictably. | SQL Analytics Endpoint / Spark add cold-start and file-listing overhead under repeated scans. |
| **Time-series & alerting fit** | Native operators (`bin()`, `arg_max()`, `make-series`) and direct Activator integration. | Needs custom SQL windowing or streaming state to replicate continuous threshold evaluation. |
 
### Decoupled CI/CD Validation
 
Fabric's Git integration syncs workspace metadata but does not enforce pre-merge tests, syntax checks or data-contract verification. To close that gap, producer logic and data-quality assertions live in testable Python modules validated by GitHub Actions before deployment to the workspace.
 
## Project Evidence
 
**Workspace topology**
 
![Workspace topology](screenshots/01-workspace.png)
 
**Eventstream ingestion & routing (`es_ops_test`)**
 
![Eventstream ingestion and routing](screenshots/02-eventstream.png)
 
**Eventhouse schema & KQL Queryset (`operations_events`)**
 
![Eventhouse schema and KQL Queryset](screenshots/03-kql-queryset.png)
 
**Real-Time Dashboard monitoring**
 
![Real-Time Dashboard](screenshots/04-realtime-dashboard.png)
 
**Activator rule `Critical Equipment Temperature Rule`** (monitor `max_temperature_c` per `equipment_id`, condition *is greater than 85*, every time the condition is met)
 
![Activator alert rule](screenshots/05-activator.png)
 
**GitHub Actions CI pipeline run**
 
![GitHub Actions CI run](screenshots/06-ci-pipeline.png)
 
## CI/CD & Testing
 
CI runs via GitHub Actions (`.github/workflows/ci.yml`) on every push to `main`.
 
### Pipeline Stages
 
1. **Environment provisioning**: `ubuntu-latest` runner, repository checkout, Python setup, installation of dependencies (`pytest`, `azure-eventhub`, etc.).
2. **Python syntax validation**: compilation of Python sources (`py_compile` / AST verification) to catch regressions before code reaches Fabric.
3. **Data-quality & business-logic tests (`pytest`)**: `test_data_quality.py` verifies:
   - **Schema integrity**: every generated event has all 11 columns of the `operations_events` contract.
   - **Non-null constraints**: no null or empty values in keys and sensor metrics.
   - **Classification logic**: threshold-based `severity` / `status` classification behaves deterministically.
 
Run the tests locally before committing:
 
```bash
pytest test_data_quality.py -v
```
 
## Validation Results
 
Data-quality audit of the synthetic telemetry ingested into `operations_events`:
 
| Check | Result |
|---|---|
| Dataset volume | 30 rows (audit batch) |
| Duplicate `event_id` | 0 |
| Missing `facility_id` / `equipment_id` | 0 / 0 |
| Missing `temperature_c` / `vibration_mm_s` | 0 / 0 |
| Domain validity | `temperature_c` 60–105 °C, `vibration_mm_s` 1.5–10.5, `pressure_bar` 2.0–6.0, `energy_kw` 10–60: all within generator ranges |
| Threshold logic | `pytest` confirms threshold-based severity classification, no regression |
 
## Known Limitations
 
Documented explicitly to reflect production-readiness realities.
 
### 1. Hardcoded connection string placeholder (`Notebook_1`)
 
- **Constraint**: `Notebook_1` holds a placeholder for the Eventstream SAS connection string. Azure Key Vault / `mssparkutils.credentials` are deliberately out of scope.
- **Impact**: the operator must paste a valid connection string before running and remove it before committing. Not production-grade without a secret store.
 
### 2. Disaster recovery gap on the Real-Time Dashboard
 
- **Constraint**: restoring into a clean workspace via Fabric Git integration fails on the Real-Time Dashboard artifact with `InvalidArtifactDefinitionFormat`.
- **Impact**: Git sync cannot be the sole DR strategy for the visualization layer. After workspace loss or migration, recreate the dashboard against `eh_real_time_operations` or promote it with Fabric Deployment Pipelines from an intact workspace.
 
### 3. Threshold boundary mismatch (Activator vs. Dashboard)
 
- **Constraint**: Activator uses a strict `temperature_c > 85`, while the generator (`status = Critical`) and the dashboard use `temperature_c >= 85`.
- **Impact**: a reading of exactly 85.0 °C is labeled `Critical` and highlighted on the dashboard but fires no Activator notification. Aligning the rules is a tracked remediation item.
 
### 4. Small synthetic dataset, latency not benchmarked
 
- **Constraint**: validation covers a 30-row synthetic batch; end-to-end latency was observed, not formally measured.
- **Impact**: results demonstrate correctness of the pipeline and contract, not throughput or latency at production scale.
 
## How to Reproduce
 
### Prerequisites
 
- A Microsoft Fabric workspace on an active capacity (F-SKU or Fabric Trial) with Real-Time Intelligence enabled.
- A fork or clone of this repository.
 
### Deployment
 
1. **Connect the workspace via Git integration**
   - Create a new, clean Fabric workspace.
   - Go to **Workspace settings → Git integration**, connect this repository on `main` and **Sync**.
   - *DR workaround*: if sync fails on the Real-Time Dashboard (`InvalidArtifactDefinitionFormat`), exclude that item from the sync, let `Notebook_1`, `es_ops_test`, `eh_real_time_operations`, the KQL Queryset and Activator deploy, then recreate the dashboard manually.
 
2. **Get the Eventstream connection string**
   - Open `es_ops_test`, select the **Custom App** source node.
   - Under **SAS Key Authentication**, copy **Connection string-primary key**.
 
3. **Insert it into `Notebook_1`**
   - Paste it into the placeholder variable near the top of the producer script.
   - **Never commit the populated notebook.**
 
4. **Run the generator**
   - Attach the default Spark session and choose **Run all** to stream the 30-row synthetic batch (or a continuous stream) into `es_ops_test`.
 
5. **Verify ingestion & alerting**
   - In `eh_real_time_operations` run `operations_events | take 50` and confirm all 11 columns land.
   - Check the Real-Time Dashboard for live updates and formatting at `>= 85 °C`.
   - Check Activator fires on events above 85 °C (`> 85`).
 
## License
 
Released under the [MIT License](LICENSE).
