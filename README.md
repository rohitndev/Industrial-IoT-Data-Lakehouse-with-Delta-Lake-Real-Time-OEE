# Industrial IoT Data Lakehouse with Real-Time Overall Equipment Effectiveness (OEE)

*A college-level, fully-working backend prototype of an Industrial IoT (IIoT) Data Lakehouse.*

```text
💡 Click "⋮≡" at the top right to show the table of contents.
```

## **Project Overview**

![project-overview](./screenshots/project-overview.jpeg)

This is an **end-to-end Data Engineering project** for the manufacturing industry that ingests machine sensor telemetry, processes it through a **Bronze → Silver → Gold medallion pipeline**, computes **real-time OEE (Overall Equipment Effectiveness)**, detects abnormal readings with an **Isolation Forest**, and serves the results through a **DuckDB-backed REST API**.

**The project was created to practice and demonstrate the full cycle of a streaming data platform** — covering IoT ingestion, schema validation, medallion lakehouse storage, real-time metric computation, unsupervised anomaly detection, and an analytics serving layer — all running on a single laptop with one command.

Manufacturing plants generate millions of sensor events per day from CNC machines, conveyor belts and HVAC units, but that data is usually locked inside proprietary SCADA/PLC systems. This project builds an **open lakehouse** that unifies that telemetry and turns it into actionable operations analytics.

The original portfolio design runs on GCP (MQTT → Pub/Sub → Dataflow → Apache Iceberg on GCS → DuckDB + Looker/Grafana). This prototype keeps the **same architecture and data flow** but replaces the cloud services with a laptop-friendly stack so it runs anywhere:

| Production component | Prototype stand-in |
|----------------------|--------------------|
| Eclipse Mosquitto MQTT + GCP Pub/Sub | In-process **MQTT telemetry simulator** |
| Apache Beam / Dataflow | Plain-Python **streaming pipeline** |
| Apache Iceberg on GCS | **DuckDB** medallion tables (Bronze/Silver/Gold) |
| Isolation Forest as Dataflow DoFn | **scikit-learn Isolation Forest** scored inline |
| Looker Studio / Grafana | **FastAPI** REST endpoints |

**What it does, end to end:**
1. Simulates MQTT sensor readings for a 12-machine fleet (CNC / HVAC / Conveyor).
2. Validates and lands them in a DuckDB lakehouse (with a dead-letter queue for bad rows).
3. Computes OEE = Availability × Performance × Quality per machine/shift/date.
4. Flags abnormal sensor readings with an Isolation Forest model.
5. Serves OEE metrics and anomaly alerts over a REST API.

## **Table of Contents**:

1. [Project Architecture](#1-project-architecture)
    - 1.1 [High-Level Architecture Diagram](#11-high-level-architecture-diagram)
    - 1.2 [Data Flow (Medallion: Bronze → Silver → Gold)](#12-data-flow-medallion-bronze--silver--gold)
2. [Project Structure](#2-project-structure)
    - 2.1 [Repository Layout](#21-repository-layout)
    - 2.2 [Module Responsibilities](#22-module-responsibilities)
3. [Core Components](#3-core-components)
    - 3.1 [MQTT Telemetry Simulator (Ingestion)](#31-mqtt-telemetry-simulator-ingestion)
    - 3.2 [Streaming Pipeline (Validation + Enrichment)](#32-streaming-pipeline-validation--enrichment)
    - 3.3 [Real-Time OEE Engine](#33-real-time-oee-engine)
    - 3.4 [Isolation Forest Anomaly Detection](#34-isolation-forest-anomaly-detection)
    - 3.5 [DuckDB Lakehouse + Analyst Queries](#35-duckdb-lakehouse--analyst-queries)
    - 3.6 [FastAPI Serving Layer](#36-fastapi-serving-layer)
4. [Prerequisites](#4-prerequisites)
5. [Steps to Run This Project](#5-steps-to-run-this-project)
6. [API Reference](#6-api-reference)
7. [Testing](#7-testing)
8. [Kaggle Notebook](#8-kaggle-notebook)
9. [Conclusion](#9-conclusion)
10. [Appendix](#10-appendix)
    - 10.1 [Designs Gallery](#101-designs-gallery)

## Prerequisites:

- **Python 3.10 or newer** (tested on 3.12)
- **pip** for installing dependencies
- ~150 MB free disk space (for the DuckDB lakehouse file + Python packages)
- *(Optional)* Docker, only if you want to run the real Mosquitto/InfluxDB/Grafana stack in [docker/](./docker/docker-compose.yml)

No GCP account, no Spark cluster, and no GPU are required — the whole lakehouse runs in-process.

## 1. Project Architecture

- An **open lakehouse** that mirrors the portfolio's GCP design on a single machine.
- Sensor telemetry flows left-to-right: **simulate → validate → store → analyse → serve**.

### 1.1 High-Level Architecture Diagram

![architecture](./screenshots/architecture.jpeg)

From the **"Industrial IoT Lakehouse Architecture"** image, the data crosses four planes:
1. **Factory Floor** — a fleet of 12 machines (CNC / HVAC / Conveyor) emits sensor telemetry. Defined in [data/simulators/machines.py](./data/simulators/machines.py).
2. **Ingestion** — the [MQTT telemetry simulator](./src/mqtt/simulator.py) produces JSON payloads shaped exactly like a real MQTT message body.
3. **Streaming** — the [streaming pipeline](./src/streaming/pipeline.py) validates each message, routes good rows to Bronze and bad rows to the dead-letter queue, then builds Silver and Gold.
4. **Lakehouse** — [DuckDB](./src/duckdb/lakehouse.py) stores the medallion tables and answers analyst SQL in sub-second time, which the [FastAPI service](./src/api/main.py) exposes over HTTP.

Anomaly scoring runs **inline** on the stream (zero extra latency), exactly like the Dataflow DoFn in the original design.

### 1.2 Data Flow (Medallion: Bronze → Silver → Gold)

![data-flow-medallion](./screenshots/data-flow-medallion.jpeg)

The lakehouse follows the **medallion architecture**, with the schema/partition contract defined in [src/iceberg/schemas.py](./src/iceberg/schemas.py):

- **Bronze** — raw MQTT JSON exactly as received (audit/replay), invalid rows go to a dead-letter queue.
- **Silver** — schema-validated + enriched with an anomaly score and flag.
- **Gold** — aggregated OEE metrics partitioned by `machine_id / shift / date`.

## 2. Project Structure

### 2.1 Repository Layout

```text
industrial-iot-lakehouse/
├── src/
│   ├── mqtt/             # IoT ingestion — MQTT telemetry simulator
│   │   └── simulator.py
│   ├── streaming/        # Stream processing — validation, OEE compute
│   │   ├── pipeline.py
│   │   └── oee.py
│   ├── models/           # Isolation Forest anomaly detector
│   │   └── anomaly.py
│   ├── iceberg/          # Lakehouse table schemas + partition spec
│   │   └── schemas.py
│   ├── duckdb/           # Lake storage + OLAP queries
│   │   ├── lakehouse.py
│   │   └── queries.py
│   └── api/              # FastAPI serving layer (dashboards stand-in)
│       └── main.py
├── pipelines/            # Orchestration — end-to-end batch driver
│   └── run_pipeline.py
├── data/
│   └── simulators/       # Machine fleet definition + nominal ranges
│       └── machines.py
├── infrastructure/       # Terraform reference (GCP) — not needed locally
├── docker/               # Optional Mosquitto + InfluxDB + Grafana stack
├── dashboards/           # Looker/Grafana mapping notes
├── tests/                # pytest unit tests
├── kaggle/               # Kaggle notebook
├── requirements.txt
└── README.md
```

### 2.2 Module Responsibilities

Each folder maps to one architecture layer (ingestion, processing, storage, model, serving) so the codebase reads like the diagram.

| Module | Architecture layer | File |
|--------|--------------------|------|
| MQTT simulator | Ingestion | [src/mqtt/simulator.py](./src/mqtt/simulator.py) |
| Streaming pipeline | Stream processing | [src/streaming/pipeline.py](./src/streaming/pipeline.py) |
| OEE engine | Real-time metrics | [src/streaming/oee.py](./src/streaming/oee.py) |
| Anomaly model | ML scoring | [src/models/anomaly.py](./src/models/anomaly.py) |
| Table schemas | Lakehouse contract | [src/iceberg/schemas.py](./src/iceberg/schemas.py) |
| DuckDB store | Lake storage + OLAP | [src/duckdb/lakehouse.py](./src/duckdb/lakehouse.py) · [queries.py](./src/duckdb/queries.py) |
| FastAPI service | Serving / dashboards | [src/api/main.py](./src/api/main.py) |
| Pipeline driver | Orchestration | [pipelines/run_pipeline.py](./pipelines/run_pipeline.py) |

## 3. Core Components

### 3.1 MQTT Telemetry Simulator (Ingestion)

The [MQTT telemetry simulator](./src/mqtt/simulator.py) generates JSON readings for 12 machines across 30-second windows, occasionally injecting fault signatures so the anomaly detector has something to catch.

In the full architecture, factory sensors publish JSON telemetry over MQTT to an Eclipse Mosquitto broker, which bridges to GCP Pub/Sub. For a self-contained prototype we generate the *same JSON payload* in-process so the rest of the pipeline is identical to a real deployment. Each reading is shaped exactly like an MQTT message body:

```json
{
  "machine_id": "CNC-01",
  "machine_type": "CNC",
  "shift": "A",
  "event_ts": "2026-06-04T08:15:30",
  "temperature_c": 58.2,
  "vibration_mm_s": 2.1,
  "spindle_rpm": 8200,
  "power_kw": 9.4,
  "units_produced": 12,
  "units_defective": 0,
  "planned_runtime_s": 30,
  "actual_runtime_s": 28
}
```

The fleet and its nominal sensor envelopes are defined in [data/simulators/machines.py](./data/simulators/machines.py).

### 3.2 Streaming Pipeline (Validation + Enrichment)

The [streaming pipeline](./src/streaming/pipeline.py) is the prototype's equivalent of the Apache Beam / Dataflow job. It runs the medallion flow end-to-end:

- **Bronze ingest** — `validate_reading()` is a schema gate: a reading is rejected (sent to the dead-letter queue) when a field is missing or a sensor value falls outside the physically-valid envelope. Good rows land in `bronze_raw`, bad rows in `dead_letter`.
- **Silver build** — the [Isolation Forest](./src/models/anomaly.py) is trained on the batch and scores every row inline; the anomaly score and flag are attached.
- **Gold build** — Silver is aggregated into the OEE table via [aggregate_gold_oee()](./src/streaming/oee.py).

### 3.3 Real-Time OEE Engine

![oee-engine](./screenshots/oee-engine.jpeg)

The [OEE engine](./src/streaming/oee.py) implements the ISO 22400 standard at both window and roll-up level:

- **Availability** = actual_runtime / planned_runtime
- **Performance** = actual_output / theoretical_max_output
- **Quality** = good_units / total_units
- **OEE** = Availability × Performance × Quality

`compute_window_oee()` scores a single 30-second telemetry window, while `aggregate_gold_oee()` rolls readings up by `machine_id / shift / event_date` to match the Iceberg partition spec.

### 3.4 Isolation Forest Anomaly Detection

![anomaly-detection](./screenshots/anomaly-detection.jpeg)

The [anomaly model](./src/models/anomaly.py) wraps scikit-learn's `IsolationForest` in a tiny class that the streaming pipeline calls the same way a Dataflow DoFn would. It is an **unsupervised** model scoring four physical sensor channels — temperature, vibration, spindle RPM and power draw — to flag degradation. In production this model is served inline so every sensor reading is scored with zero added latency.

### 3.5 DuckDB Lakehouse + Analyst Queries

[DuckDB](./src/duckdb/lakehouse.py) is an embedded, in-process OLAP engine that plays two roles from the architecture diagram at once:

- **Lake Storage** → persists the Bronze / Silver / Gold medallion tables (a single `.duckdb` file stands in for Parquet on GCS).
- **OLAP Engine** → answers analyst SQL in sub-second time.

The analyst query catalogue in [src/duckdb/queries.py](./src/duckdb/queries.py) powers both the CLI summary and the REST API (plant OEE, OEE by line, OEE by machine, top anomalies, worst machines).

### 3.6 FastAPI Serving Layer

The [FastAPI service](./src/api/main.py) exposes the Gold OEE metrics and Silver anomaly feed over HTTP. It stands in for the Looker Studio / Grafana dashboards in the architecture diagram — any BI tool or frontend can consume these JSON endpoints. See [dashboards/README.md](./dashboards/README.md) for how each endpoint maps to a dashboard panel.

## 4. Prerequisites

- **Python 3.10 or newer** (tested on 3.12)
- **pip** for installing dependencies — see [requirements.txt](./requirements.txt)
- ~150 MB free disk space (for the DuckDB lakehouse file + Python packages)
- *(Optional)* Docker, only if you want to run the real Mosquitto/Grafana stack in [docker/docker-compose.yml](./docker/docker-compose.yml)

No GCP account, no Spark cluster, and no GPU are required — the whole lakehouse runs in-process.

## 5. Steps to Run This Project

```bash
# 1. (Recommended) create a virtual environment
python -m venv .venv
# Windows:
.venv\Scripts\activate
# macOS / Linux:
source .venv/bin/activate

# 2. Install dependencies
pip install -r requirements.txt

# 3. Run the end-to-end pipeline (simulate -> Bronze -> Silver -> Gold + OEE + anomalies)
python -m pipelines.run_pipeline

# 4. Start the REST API
uvicorn src.api.main:app --reload

# 5. Open the interactive API docs in your browser
#    http://127.0.0.1:8000/docs

# 6. (Optional) run the tests
pytest -q
```

When you run step 3, the [pipeline driver](./pipelines/run_pipeline.py) prints a plant OEE summary to the terminal:

![pipeline-terminal](./screenshots/pipeline-terminal.jpeg)

```text
Industrial IoT Lakehouse - pipeline starting...
Bronze ingested : 1440 readings
Dead-letter rows: 0
Silver built    : 1440 rows, 72 anomalies flagged
Gold built      : 12 machine/shift/date OEE rows

=== Plant-wide OEE ===
 avg_availability  avg_performance  avg_quality  plant_oee
            0.961            0.771        0.972       0.72

=== OEE by production line ===
    line  avg_oee  units  defects  anomalies
Conveyor    0.738   5616      127         13
    HVAC    0.719   5552      163          0
     CNC    0.703   5480      172         59

=== Lowest-OEE machines (maintenance focus) ===
machine_id machine_type    oee  anomaly_count
    CNC-04          CNC 0.6769             13
   HVAC-01         HVAC 0.7055              0

=== Top anomaly readings ===
machine_id machine_type shift            event_ts  temperature_c  vibration_mm_s  power_kw  anomaly_score
    CNC-01          CNC     A 2026-06-04 06:04:30          105.0             9.9      24.0        -0.1906

Lakehouse tables: bronze=1440 silver=1440 gold=12
Pipeline complete. Start the API with:  uvicorn src.api.main:app --reload
```

## 6. API Reference

Once the API is running (`uvicorn src.api.main:app --reload`), the interactive Swagger UI is available at `http://127.0.0.1:8000/docs`:

![api-swagger](./screenshots/api-swagger.jpeg)

| Method | Endpoint                | Description                                   |
|--------|-------------------------|-----------------------------------------------|
| GET    | `/`                     | Service info + endpoint list                  |
| GET    | `/health`               | Lakehouse connectivity check                  |
| GET    | `/oee/plant`            | Plant-wide average OEE and its three factors  |
| GET    | `/oee/by-line`          | OEE grouped by line (CNC / HVAC / Conveyor)   |
| GET    | `/oee/by-machine`       | Per-machine OEE (lowest first)                |
| GET    | `/anomalies`            | Top anomaly readings from the Isolation Forest|
| GET    | `/machines/{machine_id}`| OEE + anomaly count for a single machine      |

All endpoints are defined in [src/api/main.py](./src/api/main.py). Example response for `GET /oee/plant`:

![api-response](./screenshots/api-response.jpeg)

```json
{
  "avg_availability": 0.961,
  "avg_performance": 0.771,
  "avg_quality": 0.972,
  "plant_oee": 0.72
}
```

Example response for `GET /machines/CNC-04`:

```json
[
  {
    "machine_id": "CNC-04",
    "machine_type": "CNC",
    "shift": "A",
    "event_date": "2026-06-04",
    "availability": 0.9497,
    "performance": 0.7422,
    "quality": 0.9603,
    "oee": 0.6769,
    "total_units": 1336,
    "defective_units": 53,
    "anomaly_count": 13
  }
]
```

## 7. Testing

```bash
pytest -q
```

![tests-terminal](./screenshots/tests-terminal.jpeg)

```text
......                                                                   [100%]
6 passed in 1.63s
```

The suite covers the OEE formula in [tests/test_oee.py](./tests/test_oee.py) (perfect window, factor product, zero-division safety, Gold partitioning) and the Isolation Forest detector in [tests/test_anomaly.py](./tests/test_anomaly.py) (flags injected faults, requires fitting before scoring).

## 8. Kaggle Notebook

A polished, presentation-ready notebook lives in [kaggle/industrial-iot-lakehouse.ipynb](./kaggle/industrial-iot-lakehouse.ipynb). It walks through building the lakehouse from scratch: synthetic IIoT data generation, exploratory analysis, real-time OEE calculation, and Isolation Forest anomaly detection — with charts throughout.

![kaggle-notebook](./screenshots/kaggle-notebook.jpeg)

See [kaggle/README.md](./kaggle/README.md) for how to upload and run it.

## 9. Conclusion

From this project, we learned how to:
- **Design a streaming data architecture** and select the right tool for each layer (ingestion, processing, storage, serving).
- **Simulate IoT telemetry** shaped exactly like real MQTT messages so the pipeline mirrors a production deployment.
- **Build a medallion lakehouse** (Bronze → Silver → Gold) with schema validation and a dead-letter queue for fault tolerance.
- **Compute real-time OEE** following the ISO 22400 standard at both window and roll-up level.
- **Apply unsupervised machine learning** (Isolation Forest) inline on the stream to flag equipment degradation.
- **Serve analytics over a REST API** as a stand-in for BI dashboards, runnable entirely on a laptop.

***Thank you for reading, happy learning.***

## 10. Appendix

The production cloud target (GCP Pub/Sub, Dataflow, Iceberg on GCS, Looker/Grafana) is sketched as a Terraform reference in [infrastructure/README.md](./infrastructure/README.md) — none of it is required to run the prototype locally.

### 10.1 Designs Gallery

- Project Overview
![Project Overview](./screenshots/project-overview.jpeg)
- High-Level Architecture
![High-Level Architecture](./screenshots/architecture.jpeg)
- Medallion Data Flow (Bronze → Silver → Gold)
![Medallion Data Flow](./screenshots/data-flow-medallion.jpeg)
- Real-Time OEE Engine
![Real-Time OEE Engine](./screenshots/oee-engine.jpeg)
- Isolation Forest Anomaly Detection
![Isolation Forest Anomaly Detection](./screenshots/anomaly-detection.jpeg)

## Tech Stack

`Python` · `DuckDB` · `pandas` · `scikit-learn (Isolation Forest)` · `FastAPI` · `Uvicorn` · `pytest`

## License

Educational / portfolio use.
