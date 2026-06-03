"""
MQTT Telemetry Simulator (IoT Ingestion layer).

In the full architecture, factory sensors publish JSON telemetry over MQTT to an
Eclipse Mosquitto broker, which bridges to GCP Pub/Sub. For a self-contained
prototype we generate the *same JSON payload* in-process so the rest of the
pipeline is identical to a real deployment.

Each reading is a dict shaped exactly like an MQTT message body:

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
"""

import random
from datetime import datetime, timedelta

from data.simulators.machines import FLEET, NOMINAL_RANGES, SHIFTS


def _sample_in_range(low, high):
    return round(random.uniform(low, high), 2)


def _shift_for_hour(hour: int) -> str:
    """Map an hour-of-day to a production shift (8h shifts)."""
    if 6 <= hour < 14:
        return "A"
    if 14 <= hour < 22:
        return "B"
    return "C"


def generate_reading(machine, ts, inject_anomaly: bool = False):
    """Generate a single MQTT-style telemetry reading for one machine."""
    mtype = machine["machine_type"]
    ranges = NOMINAL_RANGES[mtype]

    reading = {
        "machine_id": machine["machine_id"],
        "machine_type": mtype,
        "shift": _shift_for_hour(ts.hour),
        "event_ts": ts.replace(microsecond=0).isoformat(),
        "temperature_c": _sample_in_range(*ranges["temperature_c"]),
        "vibration_mm_s": _sample_in_range(*ranges["vibration_mm_s"]),
        "spindle_rpm": int(_sample_in_range(*ranges["spindle_rpm"])),
        "power_kw": _sample_in_range(*ranges["power_kw"]),
    }

    # Production counters for the 30s window this reading represents
    produced = random.randint(8, 15)
    defective = random.choices([0, 1, 2], weights=[88, 9, 3])[0]
    planned = 30
    actual = random.choice([28, 29, 30, 30, 30])  # occasional micro-stops

    # Inject a degradation/fault signature for anomaly-detection demos
    if inject_anomaly:
        reading["temperature_c"] = round(ranges["temperature_c"][1] * 1.4, 2)
        reading["vibration_mm_s"] = round(ranges["vibration_mm_s"][1] * 2.2, 2)
        reading["power_kw"] = round(ranges["power_kw"][1] * 1.6, 2)
        defective = random.randint(3, 6)
        actual = random.randint(10, 20)  # heavy downtime

    reading.update(
        {
            "units_produced": produced,
            "units_defective": defective,
            "planned_runtime_s": planned,
            "actual_runtime_s": actual,
        }
    )
    return reading


def stream_telemetry(windows: int = 60, anomaly_rate: float = 0.03, seed: int = 42):
    """
    Yield telemetry for the whole fleet across `windows` 30-second windows.

    Roughly `anomaly_rate` of readings carry an injected fault signature so the
    Isolation Forest has something to catch.
    """
    random.seed(seed)
    start = datetime(2026, 6, 4, 6, 0, 0)

    for w in range(windows):
        ts = start + timedelta(seconds=30 * w)
        for machine in FLEET:
            inject = random.random() < anomaly_rate
            yield generate_reading(machine, ts, inject_anomaly=inject)


if __name__ == "__main__":
    # Quick smoke test: print the first few simulated MQTT messages
    import json

    for i, msg in enumerate(stream_telemetry(windows=1)):
        print(json.dumps(msg))
        if i >= 4:
            break
