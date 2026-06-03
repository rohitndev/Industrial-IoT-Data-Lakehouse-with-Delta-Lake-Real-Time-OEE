"""
Real-Time OEE computation (ISO 22400).

OEE = Availability x Performance x Quality

  Availability = actual_runtime / planned_runtime
  Performance  = actual_output  / theoretical_max_output
  Quality      = good_units      / total_units

This module computes OEE both per-reading (the streaming 30s window) and as a
roll-up grouped by machine / shift / date for the Gold table.
"""

import pandas as pd

# Theoretical max units a healthy machine produces in one 30s window.
IDEAL_UNITS_PER_WINDOW = 15


def _safe_ratio(numerator, denominator):
    return numerator / denominator if denominator else 0.0


def compute_window_oee(reading: dict) -> dict:
    """Compute the three OEE factors for a single telemetry window."""
    availability = _safe_ratio(
        reading["actual_runtime_s"], reading["planned_runtime_s"]
    )
    performance = min(
        1.0, _safe_ratio(reading["units_produced"], IDEAL_UNITS_PER_WINDOW)
    )
    good_units = reading["units_produced"] - reading["units_defective"]
    quality = _safe_ratio(good_units, reading["units_produced"])

    return {
        "availability": round(availability, 4),
        "performance": round(performance, 4),
        "quality": round(quality, 4),
        "oee": round(availability * performance * quality, 4),
    }


def aggregate_gold_oee(silver_df: pd.DataFrame) -> pd.DataFrame:
    """
    Roll Silver readings up into the Gold OEE table, partitioned by
    machine_id / shift / event_date (matching the Iceberg partition spec).
    """
    grouped = silver_df.groupby(
        ["machine_id", "machine_type", "shift", "event_date"], as_index=False
    ).agg(
        total_units=("units_produced", "sum"),
        defective_units=("units_defective", "sum"),
        planned_runtime=("planned_runtime_s", "sum"),
        actual_runtime=("actual_runtime_s", "sum"),
        windows=("units_produced", "count"),
        anomaly_count=("is_anomaly", "sum"),
    )

    grouped["availability"] = (
        grouped["actual_runtime"] / grouped["planned_runtime"]
    ).round(4)
    grouped["performance"] = (
        grouped["total_units"] / (grouped["windows"] * IDEAL_UNITS_PER_WINDOW)
    ).clip(upper=1.0).round(4)
    good = grouped["total_units"] - grouped["defective_units"]
    grouped["quality"] = (good / grouped["total_units"]).round(4)
    grouped["oee"] = (
        grouped["availability"] * grouped["performance"] * grouped["quality"]
    ).round(4)

    return grouped[
        [
            "machine_id",
            "machine_type",
            "shift",
            "event_date",
            "availability",
            "performance",
            "quality",
            "oee",
            "total_units",
            "defective_units",
            "anomaly_count",
        ]
    ]
