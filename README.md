# DE-02 · Industrial IoT Data Lakehouse with Real-Time OEE

> A college-level, fully-working backend prototype of an **Industrial IoT (IIoT) Data Lakehouse** that ingests machine sensor telemetry, processes it through a Bronze → Silver → Gold medallion pipeline, computes **real-time OEE (Overall Equipment Effectiveness)**, detects anomalies with an **Isolation Forest**, and serves the results through a **DuckDB-backed REST API**.

---

## Project Overview

Manufacturing plants generate millions of sensor events per day from CNC machines, conveyor belts and HVAC units, but that data is usually locked inside proprietary SCADA/PLC systems. This project builds an **open lakehouse** that unifies that telemetry and turns it into actionable operations analytics.

The original portfolio design runs on GCP (MQTT → Pub/Sub → Dataflow → Apache Iceberg on GCS → DuckDB + Looker/Grafana). This prototype keeps the **same architecture and data flow** but replaces the cloud services with a single laptop-friendly stack so it runs anywhere with one command:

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

---

## Table of Contents

1. **Project Architecture**
   - 1.1 High-Level Architecture Diagram
   - 1.2 Data Flow (Medallion: Bronze → Silver → Gold)
2. **Project Structure**
   - 2.1 Repository Layout
   - 2.2 Module Responsibilities
3. **Core Components**
   - 3.1 MQTT Telemetry Simulator (Ingestion)
   - 3.2 Streaming Pipeline (Validation + Enrichment)
   - 3.3 Real-Time OEE Engine
   - 3.4 Isolation Forest Anomaly Detection
   - 3.5 DuckDB Lakehouse + Analyst Queries
   - 3.6 FastAPI Serving Layer
4. **Prerequisites**
5. **Steps to Run This Project**
6. **API Reference**
7. **Testing**
8. **Kaggle Notebook**

---

## Architecture Diagram

```
 ┌─────────────────────────────────────────────────────────────────────┐
 │                       DE-02 ARCHITECTURE                             │
 └─────────────────────────────────────────────────────────────────────┘

   [Factory Floor]        [Ingestion]        [Streaming]         [Lakehouse]
  ┌──────────────┐      ┌────────────┐     ┌────────────┐      ┌────────────┐
  │ 12 Machines  │ MQTT │   MQTT     │     │  Streaming │      │   DuckDB   │
  │ CNC / HVAC / │─────>│  Telemetry │────>│  Pipeline  │─────>│ Bronze /   │
  │  Conveyor    │      │ Simulator  │     │ (validate, │      │ Silver /   │
  └──────────────┘      └────────────┘     │  enrich)   │      │  Gold      │
                                           └─────┬──────┘      └─────┬──────┘
                                                 │                   │
                              ┌──────────────────┴───────┐           │
                              v                           v           v
                       ┌─────────────┐            ┌──────────────────────┐
                       │  Isolation  │            │   DuckDB OLAP + SQL   │
                       │   Forest    │            │   (sub-second query)  │
                       │  (anomaly)  │            └──────────┬───────────┘
                       └─────────────┘                       │
                                                             v
                                                  ┌──────────────────────┐
                                                  │   FastAPI REST API    │
                                                  │  /oee  /anomalies     │
                                                  └──────────────────────┘
```

---

## Table of Contents — Explained (in brief)

### 1. Project Architecture
- An **open lakehouse** that mirrors the portfolio's GCP design on a single machine.
- Sensor telemetry flows left-to-right: **simulate → validate → store → analyse → serve**.

#### 1.1 High-Level Architecture Diagram
- Shows the four planes: Factory Floor, Ingestion, Streaming, Lakehouse.
- Anomaly scoring runs **inline** on the stream (zero extra latency), exactly like the Dataflow DoFn in the original design.

#### 1.2 Data Flow (Medallion: Bronze → Silver → Gold)
- **Bronze** — raw MQTT JSON exactly as received (audit/replay), invalid rows go to a dead-letter queue.
- **Silver** — schema-validated + enriched with an anomaly score and flag.
- **Gold** — aggregated OEE metrics partitioned by `machine_id / shift / date`.

### 2. Project Structure
#### 2.1 Repository Layout
- Mirrors the portfolio repo: `src/mqtt`, `src/streaming`, `src/models`, `src/iceberg`, `src/duckdb`, plus `pipelines/`, `tests/`, `docker/`, `infrastructure/`, `dashboards/`, `kaggle/`.

#### 2.2 Module Responsibilities
- Each folder maps to one architecture layer (ingestion, processing, storage, model, serving) so the codebase reads like the diagram.

### 3. Core Components
#### 3.1 MQTT Telemetry Simulator (Ingestion)
- Generates JSON readings for 12 machines across 30-second windows, occasionally injecting fault signatures.

#### 3.2 Streaming Pipeline (Validation + Enrichment)
- Validates each message, routes good rows to Bronze and bad rows to the dead-letter queue, then builds Silver and Gold.

#### 3.3 Real-Time OEE Engine
- Implements ISO 22400 **OEE = Availability × Performance × Quality** at both window and roll-up level.

#### 3.4 Isolation Forest Anomaly Detection
- Unsupervised model scoring four sensor channels (temperature, vibration, RPM, power) to flag degradation.

#### 3.5 DuckDB Lakehouse + Analyst Queries
- Embedded OLAP engine holding the medallion tables and answering analyst SQL in sub-second time.

#### 3.6 FastAPI Serving Layer
- Exposes the Gold OEE and Silver anomaly data as JSON for any dashboard or frontend.

### 4. Prerequisites
- Python 3.10+ and `pip`. No cloud account, Docker, or GPU required.

### 5. Steps to Run This Project
- Install dependencies, run the pipeline, then start the API (see commands below).

### 6. API Reference
- REST endpoints for plant/line/machine OEE and the anomaly feed.

### 7. Testing
- `pytest` unit tests covering the OEE formula and the anomaly model.

### 8. Kaggle Notebook
- A polished notebook in `kaggle/` that builds the lakehouse story end-to-end with visualisations.

---

## Project Structure

```
de02-iot-lakehouse/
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

---

## Prerequisites

- **Python 3.10 or newer** (tested on 3.12)
- **pip** for installing dependencies
- ~150 MB free disk space (for the DuckDB lakehouse file + Python packages)
- *(Optional)* Docker, only if you want to run the real Mosquitto/Grafana stack in `docker/`

No GCP account, no Spark cluster, and no GPU are required — the whole lakehouse runs in-process.

---

## Steps to Run This Project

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

When you run step 3, you will see output like this:

```
DE-02 Industrial IoT Lakehouse - pipeline starting...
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
    CNC-03          CNC 0.7067             13
    CNC-02          CNC 0.7115             15
   HVAC-04         HVAC 0.7154              0

=== Top anomaly readings ===
machine_id machine_type shift            event_ts  temperature_c  vibration_mm_s  power_kw  anomaly_score
    CNC-01          CNC     A 2026-06-04 06:04:30          105.0             9.9      24.0        -0.1906
    CNC-02          CNC     A 2026-06-04 06:00:00          105.0             9.9      24.0        -0.1858

Lakehouse tables: bronze=1440 silver=1440 gold=12
Pipeline complete. Start the API with:  uvicorn src.api.main:app --reload
```

---

## API Reference

Once the API is running (`uvicorn src.api.main:app --reload`):

| Method | Endpoint                | Description                                   |
|--------|-------------------------|-----------------------------------------------|
| GET    | `/`                     | Service info + endpoint list                  |
| GET    | `/health`               | Lakehouse connectivity check                  |
| GET    | `/oee/plant`            | Plant-wide average OEE and its three factors  |
| GET    | `/oee/by-line`          | OEE grouped by line (CNC / HVAC / Conveyor)   |
| GET    | `/oee/by-machine`       | Per-machine OEE (lowest first)                |
| GET    | `/anomalies`            | Top anomaly readings from the Isolation Forest|
| GET    | `/machines/{machine_id}`| OEE + anomaly count for a single machine      |

Example response for `GET /oee/plant`:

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

---

## Testing

```bash
pytest -q
```

```
......                                                                   [100%]
6 passed in 1.63s
```

The suite covers the OEE formula (perfect window, factor product, zero-division safety, Gold partitioning) and the Isolation Forest detector (flags injected faults, requires fitting before scoring).

---

## Kaggle Notebook

A polished, presentation-ready notebook lives in [`kaggle/de02-industrial-iot-lakehouse.ipynb`](kaggle/de02-industrial-iot-lakehouse.ipynb).
It walks through building the lakehouse from scratch: synthetic IIoT data generation, exploratory analysis, real-time OEE calculation, and Isolation Forest anomaly detection — with charts throughout. See [`kaggle/README.md`](kaggle/README.md) for how to upload and run it.

---

## Tech Stack

`Python` · `DuckDB` · `pandas` · `scikit-learn (Isolation Forest)` · `FastAPI` · `Uvicorn` · `pytest`

## License

Educational / portfolio use.
