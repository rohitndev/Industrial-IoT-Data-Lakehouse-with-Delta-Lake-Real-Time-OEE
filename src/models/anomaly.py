"""
Isolation Forest anomaly detector (Anomaly Model layer).

In production this model is served inline as a Dataflow DoFn so every sensor
reading is scored with zero added latency. Here we wrap scikit-learn's
IsolationForest in a tiny class that the streaming pipeline calls the same way.

Features used for scoring are the four physical sensor channels:
temperature, vibration, spindle RPM and power draw.
"""

import joblib
import numpy as np
from sklearn.ensemble import IsolationForest

FEATURES = ["temperature_c", "vibration_mm_s", "spindle_rpm", "power_kw"]


class AnomalyModel:
    def __init__(self, contamination: float = 0.05, random_state: int = 42):
        self.model = IsolationForest(
            n_estimators=120,
            contamination=contamination,
            random_state=random_state,
        )
        self._fitted = False

    def fit(self, df):
        """Train on a batch of readings (the Bronze stream)."""
        X = df[FEATURES].to_numpy(dtype=float)
        self.model.fit(X)
        self._fitted = True
        return self

    def score(self, df):
        """
        Return (scores, flags).

        score  : higher = more normal (sklearn decision_function)
        flag   : True when the reading is predicted to be an anomaly
        """
        if not self._fitted:
            raise RuntimeError("AnomalyModel must be fitted before scoring")
        X = df[FEATURES].to_numpy(dtype=float)
        scores = self.model.decision_function(X)
        flags = self.model.predict(X) == -1
        return np.round(scores, 4), flags

    def save(self, path: str):
        joblib.dump(self.model, path)

    @classmethod
    def load(cls, path: str):
        obj = cls()
        obj.model = joblib.load(path)
        obj._fitted = True
        return obj
