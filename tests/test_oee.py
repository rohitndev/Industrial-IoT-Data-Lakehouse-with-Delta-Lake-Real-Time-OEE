"""Unit tests for the OEE formula (ISO 22400)."""

import pandas as pd

from src.streaming.oee import compute_window_oee, aggregate_gold_oee


def test_perfect_window():
    reading = {
        "actual_runtime_s": 30,
        "planned_runtime_s": 30,
        "units_produced": 15,
        "units_defective": 0,
    }
    result = compute_window_oee(reading)
    assert result["availability"] == 1.0
    assert result["performance"] == 1.0
    assert result["quality"] == 1.0
    assert result["oee"] == 1.0


def test_oee_is_product_of_factors():
    reading = {
        "actual_runtime_s": 24,   # availability 0.8
        "planned_runtime_s": 30,
        "units_produced": 12,     # performance 0.8
        "units_defective": 3,     # quality 0.75
    }
    r = compute_window_oee(reading)
    assert r["availability"] == 0.8
    assert r["performance"] == 0.8
    assert r["quality"] == 0.75
    assert abs(r["oee"] - (0.8 * 0.8 * 0.75)) < 1e-6


def test_zero_division_is_safe():
    reading = {
        "actual_runtime_s": 0,
        "planned_runtime_s": 0,
        "units_produced": 0,
        "units_defective": 0,
    }
    r = compute_window_oee(reading)
    assert r["oee"] == 0.0


def test_gold_aggregation_partitions():
    df = pd.DataFrame(
        [
            {
                "machine_id": "CNC-01", "machine_type": "CNC", "shift": "A",
                "event_date": "2026-06-04", "units_produced": 15,
                "units_defective": 0, "planned_runtime_s": 30,
                "actual_runtime_s": 30, "is_anomaly": False,
            },
            {
                "machine_id": "CNC-01", "machine_type": "CNC", "shift": "A",
                "event_date": "2026-06-04", "units_produced": 15,
                "units_defective": 0, "planned_runtime_s": 30,
                "actual_runtime_s": 30, "is_anomaly": False,
            },
        ]
    )
    gold = aggregate_gold_oee(df)
    assert len(gold) == 1                      # one machine/shift/date partition
    assert gold.iloc[0]["oee"] == 1.0
    assert gold.iloc[0]["total_units"] == 30
