"""
End-to-end batch driver for the IIoT Lakehouse (Orchestration layer).

This is the prototype's "Airflow DAG": it runs the whole flow in order and
prints a plant OEE summary. Run it once before starting the API.

    python -m pipelines.run_pipeline

Steps:
    1. Simulate MQTT telemetry for the fleet
    2. Bronze ingest  (+ dead-letter invalid rows)
    3. Silver build   (schema validation + Isolation Forest scoring)
    4. Gold build     (real-time OEE per machine / shift / date)
    5. Persist anomaly model + print analyst summary
"""

import os

from src.duckdb.lakehouse import connect, reset_lakehouse, table_count
from src.duckdb import queries
from src.mqtt.simulator import stream_telemetry
from src.streaming.pipeline import ingest_bronze, build_silver, build_gold

MODEL_DIR = "src/models/artifacts"
WINDOWS = 120  # 120 x 30s windows ~= 1 hour of plant operation


def _print_df(con, sql, title):
    print(f"\n=== {title} ===")
    print(con.execute(sql).fetchdf().to_string(index=False))


def main():
    print("DE-02 Industrial IoT Lakehouse - pipeline starting...")
    con = connect()
    reset_lakehouse(con)

    # 1-2. Simulate + Bronze ingest
    telemetry = stream_telemetry(windows=WINDOWS, anomaly_rate=0.04)
    bronze_df, dlq_count = ingest_bronze(con, telemetry)
    print(f"Bronze ingested : {len(bronze_df)} readings")
    print(f"Dead-letter rows: {dlq_count}")

    # 3. Silver (validate + anomaly score)
    silver_df, model = build_silver(con, bronze_df)
    anomalies = int(silver_df["is_anomaly"].sum())
    print(f"Silver built    : {len(silver_df)} rows, {anomalies} anomalies flagged")

    # 4. Gold (OEE aggregation)
    gold_df = build_gold(con, silver_df)
    print(f"Gold built      : {len(gold_df)} machine/shift/date OEE rows")

    # 5. Persist the anomaly model
    os.makedirs(MODEL_DIR, exist_ok=True)
    model.save(os.path.join(MODEL_DIR, "isolation_forest.joblib"))

    # Analyst summary (sub-second DuckDB queries)
    _print_df(con, queries.PLANT_OEE, "Plant-wide OEE")
    _print_df(con, queries.OEE_BY_LINE, "OEE by production line")
    _print_df(con, queries.WORST_MACHINES, "Lowest-OEE machines (maintenance focus)")
    _print_df(con, queries.TOP_ANOMALIES, "Top anomaly readings")

    print(f"\nLakehouse tables: bronze={table_count(con, 'bronze_raw')} "
          f"silver={table_count(con, 'silver_validated')} "
          f"gold={table_count(con, 'gold_oee')}")
    print("\nPipeline complete. Start the API with:  uvicorn src.api.main:app --reload")
    con.close()


if __name__ == "__main__":
    main()
