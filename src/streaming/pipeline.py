"""
Streaming pipeline (Stream Processing layer).

This is the prototype's equivalent of the Apache Beam / Dataflow job. It runs the
medallion flow end-to-end:

    Bronze  -> ingest raw MQTT JSON (+ dead-letter invalid rows)
    Silver  -> validate schema, normalise timestamps, attach anomaly scores
    Gold    -> aggregate real-time OEE per machine / shift / date

Everything is plain pandas so it is easy to read and runs anywhere.
"""

import json
from datetime import datetime

import pandas as pd

from data.simulators.machines import NOMINAL_RANGES
from src.models.anomaly import AnomalyModel
from src.streaming.oee import aggregate_gold_oee

REQUIRED_FIELDS = [
    "machine_id",
    "machine_type",
    "shift",
    "event_ts",
    "temperature_c",
    "vibration_mm_s",
    "spindle_rpm",
    "power_kw",
    "units_produced",
    "units_defective",
    "planned_runtime_s",
    "actual_runtime_s",
]


def validate_reading(reading: dict):
    """
    Schema validation gate. Returns (ok: bool, reason: str|None).

    A reading is rejected (sent to the dead-letter queue) when a field is
    missing or a sensor value falls outside the physically-valid envelope.
    """
    for field in REQUIRED_FIELDS:
        if field not in reading or reading[field] is None:
            return False, f"missing field: {field}"

    mtype = reading["machine_type"]
    if mtype not in NOMINAL_RANGES:
        return False, f"unknown machine_type: {mtype}"

    # Hard physical bounds (3x nominal max = clearly corrupt, not just a fault)
    if reading["temperature_c"] > NOMINAL_RANGES[mtype]["temperature_c"][1] * 3:
        return False, "temperature out of physical range"

    return True, None


def ingest_bronze(con, telemetry_iter):
    """Land raw readings into Bronze; route invalid rows to the DLQ."""
    from src.duckdb.lakehouse import insert_dataframe

    good_rows, dlq_rows = [], []
    ingest_ts = datetime(2026, 6, 4, 6, 0, 0).isoformat()

    for reading in telemetry_iter:
        ok, reason = validate_reading(reading)
        if ok:
            row = dict(reading)
            row["ingest_ts"] = ingest_ts
            good_rows.append(row)
        else:
            dlq_rows.append(
                {
                    "raw_payload": json.dumps(reading),
                    "reason": reason,
                    "ingest_ts": ingest_ts,
                }
            )

    bronze_df = pd.DataFrame(good_rows)
    bronze_df["event_ts"] = pd.to_datetime(bronze_df["event_ts"])
    bronze_df["ingest_ts"] = pd.to_datetime(bronze_df["ingest_ts"])
    # Column order must match the Bronze schema
    bronze_df = bronze_df[
        REQUIRED_FIELDS + ["ingest_ts"]
    ]
    insert_dataframe(con, "bronze_raw", bronze_df)

    if dlq_rows:
        dlq_df = pd.DataFrame(dlq_rows)
        dlq_df["ingest_ts"] = pd.to_datetime(dlq_df["ingest_ts"])
        insert_dataframe(con, "dead_letter", dlq_df)

    return bronze_df, len(dlq_rows)


def build_silver(con, bronze_df: pd.DataFrame):
    """Validate+enrich Bronze into Silver, attaching Isolation Forest scores."""
    from src.duckdb.lakehouse import insert_dataframe

    # Train the anomaly model on the full batch, then score inline
    model = AnomalyModel(contamination=0.05).fit(bronze_df)
    scores, flags = model.score(bronze_df)

    silver_df = bronze_df.copy()
    silver_df["event_date"] = silver_df["event_ts"].dt.date
    silver_df["anomaly_score"] = scores
    silver_df["is_anomaly"] = flags

    silver_cols = [
        "machine_id",
        "machine_type",
        "shift",
        "event_ts",
        "event_date",
        "temperature_c",
        "vibration_mm_s",
        "spindle_rpm",
        "power_kw",
        "units_produced",
        "units_defective",
        "planned_runtime_s",
        "actual_runtime_s",
        "anomaly_score",
        "is_anomaly",
    ]
    silver_df = silver_df[silver_cols]
    insert_dataframe(con, "silver_validated", silver_df)
    return silver_df, model


def build_gold(con, silver_df: pd.DataFrame):
    """Aggregate Silver into the Gold OEE table."""
    from src.duckdb.lakehouse import insert_dataframe

    gold_df = aggregate_gold_oee(silver_df)
    insert_dataframe(con, "gold_oee", gold_df)
    return gold_df
