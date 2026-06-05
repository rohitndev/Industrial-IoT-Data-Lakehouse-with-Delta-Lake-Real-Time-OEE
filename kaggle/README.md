# Kaggle Notebook — Industrial IoT Data Lakehouse

This folder contains **`industrial-iot-lakehouse.ipynb`**, a polished,
presentation-ready notebook titled *"Building an Industrial IoT Lakehouse from
Scratch."* It tells the full Industrial IoT Data Lakehouse story in a single, self-contained notebook.

## What's inside

| Section | Content |
|---------|---------|
| 1 | Setup & imports |
| 2 | Simulating the factory floor (MQTT telemetry for 12 machines) |
| 3 | Exploratory data analysis (distributions, correlations) |
| 4 | Bronze → Silver → Gold medallion pipeline |
| 5 | Real-time OEE engine (ISO 22400) |
| 6 | Anomaly detection with Isolation Forest |
| 7 | OEE analytics & maintenance insights |
| 8 | Conclusion & next steps |

The notebook is **100% self-contained** — it generates its own synthetic IIoT
data, so it runs on Kaggle with no external dataset attached.

## How to publish on Kaggle

1. Go to **kaggle.com → Create → New Notebook**.
2. **File → Import Notebook** and upload `industrial-iot-lakehouse.ipynb`.
3. Click **Run All** — every cell executes in under a minute on a free CPU kernel.
4. Add the suggested tags: `iot`, `anomaly-detection`, `manufacturing`,
   `time-series`, `data-engineering`.
5. **Save Version → Save & Run All (Commit)** to publish.

## Regenerating the notebook

The notebook is generated from a builder script so the JSON stays valid:

```bash
python kaggle/_build_notebook.py
```
