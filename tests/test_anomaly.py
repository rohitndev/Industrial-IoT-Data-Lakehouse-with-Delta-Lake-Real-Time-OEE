"""Unit tests for the Isolation Forest anomaly detector."""

import pandas as pd

from src.models.anomaly import AnomalyModel
from src.mqtt.simulator import generate_reading
from data.simulators.machines import FLEET
from datetime import datetime


def _make_batch(n=200, anomalies=10):
    rows = []
    ts = datetime(2026, 6, 4, 6, 0, 0)
    machine = FLEET[0]
    for i in range(n):
        rows.append(generate_reading(machine, ts, inject_anomaly=(i < anomalies)))
    return pd.DataFrame(rows)


def test_model_flags_injected_faults():
    df = _make_batch()
    model = AnomalyModel(contamination=0.05).fit(df)
    scores, flags = model.score(df)
    # The injected faults should mostly be flagged as anomalies
    flagged = df.assign(is_anomaly=flags)
    injected = flagged.iloc[:10]
    assert injected["is_anomaly"].sum() >= 7
    assert len(scores) == len(df)


def test_requires_fit_before_score():
    df = _make_batch(n=10, anomalies=0)
    model = AnomalyModel()
    try:
        model.score(df)
        assert False, "expected RuntimeError"
    except RuntimeError:
        pass
