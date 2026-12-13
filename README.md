# 08_Fabric_Real-Time_Operations

![Microsoft Fabric](https://img.shields.io/badge/Microsoft%20Fabric-Real--Time%20Intelligence-0078D4?style=flat-square)
![Eventhouse](https://img.shields.io/badge/Eventhouse-KQL%20Database-2B579A?style=flat-square)
[![CI](https://github.com/kamilsoszka/08_Fabric_Real-Time-Operations/actions/workflows/ci.yml/badge.svg)](https://github.com/kamilsoszka/08_Fabric_Real-Time-Operations/actions/workflows/ci.yml)

## TL;DR

Industrial telemetry pipelines built on traditional batch Lakehouse architectures introduce minutes-to-hours of blind spots between sensor emission and anomaly detection. **08_Fabric_Real-Time_Operations** eliminates that latency gap by implementing a streaming ingestion, risk-classification, and alerting pipeline on **Microsoft Fabric Real-Time Intelligence**.

A Python telemetry generator (`Notebook_1`) emits 11-column equipment events over the Event Hubs protocol into a Fabric Eventstream (`es_ops_test`), which routes payloads directly into the `operations_events` table inside an Eventhouse KQL database (`eh_real_time_operations`). From the Eventhouse, the architecture fans out to KQL Querysets for ad-hoc diagnostics, Real-Time Dashboards for live operational monitoring, and Activator for automated threshold alerting. Code quality and telemetry contract adherence are enforced outside Fabric via a GitHub Actions CI pipeline (`.github/workflows/ci.yml`) executing `pytest` (`test_data_quality.py`) on every push to `main`.

## Table of Contents

- [Business Scenario](#business-scenario)
- [Architecture](#architecture)
- [Data Contract](#data-contract-operations_events)
- [Key Engineering Decisions](#key-engineering-decisions)
- [Project Evidence](#project-evidence)
- [CI/CD & Testing](#cicd--testing)
- [Validation Results](#validation-results)
- [Known Limitations](#known-limitations)
- [How to Reproduce](#how-to-reproduce)
- [License](#license)

## Business Scenario

Manufacturing and industrial facilities rely on continuous telemetry (temperature, vibration, pressure, and energy consumption) to detect mechanical degradation before catastrophic failure occurs. When equipment experiences thermal runaway or bearing failure, deterioration happens in seconds or minutes, not hours.

Batch-oriented ETL pipelines (e.g., scheduled Spark jobs landing Parquet/Delta tables every 15–60 minutes) are structurally unsuited for operational alerting. By the time a batch dashboard refreshes, an asset may have already tripped offline, causing unplanned downtime and cascading production losses.

This project addresses the operational requirement for:

- **Sub-second ingestion and visibility** across distributed facilities and equipment assets.
- **Deterministic risk classification** that flags hazardous operating conditions (`temperature_c > 85.0°C` or `vibration_mm_s > 8.0`) immediately upon arrival.
- **Automated incident notification** decoupled from manual dashboard polling, while retaining full raw telemetry in an analytical store for post-incident root-cause analysis.

## Architecture

### End-to-End Data Flow

```text
Notebook_1 (Telemetry Generator, Python + azure-eventhub SDK)
        |
        | AMQP / Event Hubs Protocol (SAS Key)
        v
Eventstream (es_ops_test) - Custom App Source -> Eventhouse Sink
        |
        | Direct Streaming Ingestion
        v
Eventhouse (eh_real_time_operations) - KQL Table: operations_events
        |
        +---> KQL Queryset (Ad-hoc)
        +---> Real-Time Dashboard (>= 85°C)
        +---> Activator Alert Rule (> 85°C)
```

### Data Contract (`operations_events`)

All events ingested into the Eventhouse `operations_events` table strictly adhere to an 11-column schema:

| Column Name | KQL Type | Nullable | Description |
|---|---|---|---|
| `event_id` | `string` | No | Unique UUID identifying each telemetry event |
| `event_time` | `datetime` | No | UTC timestamp of event generation |
| `facility_id` | `string` | No | Identifier for the physical plant or site |
| `equipment_id` | `string` | No | Identifier for the monitored asset |
| `event_type` | `string` | No | Classification of event (e.g., telemetry, warning, fault) |
| `severity` | `string` | No | Evaluated risk level (e.g., Normal, Warning, Critical) |
| `temperature_c` | `real` | No | Measured equipment temperature in degrees Celsius |
| `vibration_mm_s` | `real` | No | Measured vibration velocity in mm/s |
| `pressure_bar` | `real` | No | Operating pressure in bar |
| `energy_kw` | `real` | No | Electrical power consumption in kilowatts |
| `status` | `string` | No | Operational state of the equipment |

## Key Engineering Decisions

### Eventhouse (KQL) vs. Lakehouse (Delta/Spark)

For the hot-path telemetry store, **Eventhouse (KQL)** was chosen over a Lakehouse (Delta Lake) architecture. While a Lakehouse is optimal for batch transformations, historical joins, and ML feature stores, it introduces significant operational friction for high-frequency, append-only streaming telemetry:

| Architectural Dimension | Eventhouse (KQL Database) — **Selected** | Lakehouse (Delta / Spark) — Rejected for Hot Path |
|---|---|---|
| **Ingestion Latency** | Sub-second streaming ingestion directly from Eventstream with immediate query availability. | Spark Structured Streaming introduces micro-batch scheduling overhead, checkpoint I/O, and driver startup latency. |
| **Small-File Compaction** | Managed automatically by the Kusto engine via background shard merging and extent sealing; zero user tuning required. | High-frequency streaming generates thousands of small Parquet files, degrading read performance unless mitigated via scheduled `OPTIMIZE` and `VACUUM` jobs. |
| **Query Concurrency & Caching** | Native hot-cache (SSD/RAM) and inverted indexes handle high-concurrency dashboard polling and Activator evaluations with predictable millisecond latency. | SQL Analytics Endpoint / Spark queries incur cold-start penalties and file-listing overhead when scanned repeatedly by live dashboards and alert rules. |
| **Time-Series & Alerting Fit** | KQL provides native time-series operators (`bin()`, `arg_max()`, `make-series`) and direct integration with Fabric Activator triggers. | Requires custom SQL windowing or Spark streaming state management to replicate continuous threshold evaluation. |

### Decoupled CI/CD Validation

Microsoft Fabric's native Git integration synchronizes workspace metadata, but does not enforce pre-merge testing, syntax checks, or data-contract verification. To compensate for this platform gap, Python producer logic and data-quality assertions are decoupled into testable modules validated by GitHub Actions prior to workspace deployment.

## Project Evidence

**Workspace Topology**

![Workspace](screenshots/01-workspace.png)

**Eventstream Ingestion & Routing (`es_ops_test`)**

![Eventstream](screenshots/02-eventstream.png)

**Eventhouse Schema & KQL Queryset (`operations_events`)**

![KQL Queryset](screenshots/03-kql-queryset.png)

**Real-Time Dashboard Monitoring**

![Real-Time Dashboard](screenshots/04-realtime-dashboard.png)

**Activator Temperature Alert Rule**

![Activator](screenshots/05-activator.png)

**GitHub Actions CI Pipeline Execution**

![CI Pipeline](screenshots/06-ci-pipeline.png)

## CI/CD & Testing

Continuous Integration is automated via GitHub Actions (`.github/workflows/ci.yml`), triggering on every push to the `main` branch.

### Pipeline Stages

1. **Environment Provisioning**: spins up an `ubuntu-latest` runner, checks out the repository, configures Python, and installs test/runtime dependencies (`pytest`, `azure-eventhub`, etc.).
2. **Python Syntax Validation**: compiles Python source files (`py_compile` / AST verification) to catch syntax regressions before code is synchronized into Fabric.
3. **Data-Quality & Business Logic Testing (`pytest`)**: executes `test_data_quality.py`, verifying:
   - **Payload Schema Integrity**: every generated event contains all 11 required columns matching the `operations_events` contract.
   - **Non-Null Constraints**: no null or empty values across critical keys and sensor metrics.
   - **Severity Classification Logic**: records meeting `temperature_c > 85.0` or `vibration_mm_s > 8.0` are deterministically classified as `"Critical"`.

Run tests locally before committing:

```bash
pytest test_data_quality.py -v
```

## Validation Results

An end-to-end data-quality audit was conducted against the generated synthetic telemetry dataset ingested into `operations_events`:

- **Dataset Volume**: exactly 30 rows of synthetic telemetry validated.
- **Uniqueness**: 0 duplicate `event_id`s detected across the dataset.
- **Completeness (Identifiers)**: 0 missing `facility_id` and 0 missing `equipment_id` values.
- **Completeness (Sensor Readings)**: 0 missing `temperature_c` and 0 missing `vibration_mm_s` readings.
- **Domain Validity**: all numeric telemetry fields (`temperature_c`, `vibration_mm_s`, `pressure_bar`, `energy_kw`) fall within valid, physically plausible operating ranges.
- **Threshold Logic Verification**: automated `pytest` checks confirm that boundary conditions classifying `temperature_c > 85.0°C` or `vibration_mm_s > 8.0` as `"Critical"` execute accurately without regression.

## Known Limitations

The following architectural trade-offs and platform constraints are explicitly documented to reflect production-readiness realities.

### 1. Security: Hardcoded Connection String Placeholder (`Notebook_1`)

- **Constraint**: `Notebook_1` contains a hardcoded placeholder for the Eventstream SAS connection string. Azure Key Vault and `mssparkutils.credentials` integration are deliberately excluded from this demonstration scope.
- **Operational Impact**: the operator must manually insert a valid Eventstream connection string into `Notebook_1` prior to execution and ensure the secret is stripped before committing changes to Git. Not suitable for production without secret-store backing.

### 2. Disaster Recovery (DR) Failure on KQL Real-Time Dashboard

- **Constraint**: attempting a clean-workspace restoration via Microsoft Fabric's native Git integration fails when importing the KQL Real-Time Dashboard artifact, raising a Microsoft platform validation error: `InvalidArtifactDefinitionFormat`.
- **Operational Impact**: native Git sync cannot serve as a standalone DR strategy for the visualization layer. If the workspace is lost or migrated to a clean tenant/workspace, the Real-Time Dashboard must be recreated manually against `eh_real_time_operations` or promoted via Fabric Deployment Pipelines from an intact upstream workspace.

### 3. Threshold Boundary Discrepancy (Activator vs. Dashboard)

- **Constraint**: the Activator alert rule evaluates a strict greater-than threshold (`temperature_c > 85°C`), whereas the Real-Time Dashboard applies a greater-than-or-equal threshold (`temperature_c >= 85°C`).
- **Operational Impact**: a telemetry reading of exactly 85.0°C will trigger visual alert formatting on the Real-Time Dashboard without firing an automated notification in Activator. Aligning both expressions to `>= 85.0` or `> 85.0` is tracked as a configuration remediation item.

## How to Reproduce

### Prerequisites

- A Microsoft Fabric workspace backed by an active Fabric capacity (F-SKU or Fabric Trial) with Real-Time Intelligence enabled.
- A GitHub fork or clone of `08_Fabric_Real-Time_Operations`.

### Step-by-Step Deployment

1. **Connect Workspace via Fabric Git Integration**
   - Create a new, clean workspace in Microsoft Fabric.
   - Navigate to **Workspace settings > Git integration**.
   - Connect to your GitHub repository on the `main` branch and initiate **Sync**.
   - **DR Workaround**: if the sync fails on the Real-Time Dashboard artifact with `InvalidArtifactDefinitionFormat`, exclude the dashboard item from the Git sync directory, allow `Notebook_1`, `es_ops_test`, `eh_real_time_operations`, the KQL Queryset, and Activator to deploy, and recreate the Real-Time Dashboard manually.

2. **Retrieve the Eventstream Connection String**
   - Open the Eventstream item (`es_ops_test`) in your Fabric workspace.
   - Select the **Custom App** source node connected to `eh_real_time_operations`.
   - Under **SAS Key Authentication**, copy the **Connection string-primary key**.

3. **Insert Connection String into `Notebook_1`**
   - Open `Notebook_1` in the Fabric workspace.
   - Locate the connection string placeholder variable near the top of the producer script and paste the Eventstream SAS connection string copied in Step 2.
   - **Do not commit the populated notebook back to Git.**

4. **Run the Telemetry Generator**
   - Start or attach the default Fabric Spark session for `Notebook_1`.
   - Execute **Run all** to generate and stream the 30-row synthetic telemetry batch (or continuous stream) into `es_ops_test`.

5. **Verify Ingestion & Alerting**
   - Open `eh_real_time_operations` and run the KQL Queryset (`operations_events | take 50`) to confirm all 11 columns are landing with sub-second latency.
   - Inspect the Real-Time Dashboard to verify live metric updates and conditional formatting at `>= 85°C`.
   - Open Activator to confirm trigger evaluation on incoming events exceeding 85°C (`> 85`).

## License

This project is licensed under the terms described in the [LICENSE](LICENSE) file.
