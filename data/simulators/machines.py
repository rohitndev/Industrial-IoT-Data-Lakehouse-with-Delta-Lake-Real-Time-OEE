"""
Machine fleet definition for the IIoT simulation.

The PDF describes 50 machines across CNC, HVAC and Conveyor lines. To keep the
prototype lightweight we model a representative fleet of 12 machines (4 per
line). Each machine has nominal operating ranges used both by the telemetry
simulator and by the schema-validation step in the streaming pipeline.
"""

# Machine line types found on a typical factory floor
MACHINE_TYPES = ["CNC", "HVAC", "Conveyor"]

# Nominal sensor operating envelopes per machine type.
# (min, max) are the physically-valid bounds; anything outside is a hard reject.
NOMINAL_RANGES = {
    "CNC": {
        "temperature_c": (35.0, 75.0),
        "vibration_mm_s": (0.5, 4.5),
        "spindle_rpm": (4000, 12000),
        "power_kw": (3.0, 15.0),
    },
    "HVAC": {
        "temperature_c": (15.0, 40.0),
        "vibration_mm_s": (0.2, 2.0),
        "spindle_rpm": (800, 2400),
        "power_kw": (1.0, 8.0),
    },
    "Conveyor": {
        "temperature_c": (20.0, 55.0),
        "vibration_mm_s": (0.3, 3.0),
        "spindle_rpm": (200, 1500),
        "power_kw": (0.5, 6.0),
    },
}

# Production shifts (used to partition Gold OEE tables by machine/shift/date)
SHIFTS = ["A", "B", "C"]


def build_fleet(per_line: int = 4):
    """Return the list of machines that make up the simulated plant."""
    fleet = []
    for mtype in MACHINE_TYPES:
        for i in range(1, per_line + 1):
            fleet.append(
                {
                    "machine_id": f"{mtype}-{i:02d}",
                    "machine_type": mtype,
                    "line": f"{mtype}-LINE",
                }
            )
    return fleet


FLEET = build_fleet()
