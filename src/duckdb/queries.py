"""
Analyst query library (OLAP Engine layer).

A small catalogue of the sub-second DuckDB queries an analyst would run against
the Gold / Silver tables. These power both the CLI summary and the REST API.
"""

PLANT_OEE = """
SELECT
    ROUND(AVG(availability), 3) AS avg_availability,
    ROUND(AVG(performance),  3) AS avg_performance,
    ROUND(AVG(quality),      3) AS avg_quality,
    ROUND(AVG(oee),          3) AS plant_oee
FROM gold_oee;
"""

OEE_BY_MACHINE = """
SELECT machine_id, machine_type, shift,
       availability, performance, quality, oee,
       total_units, defective_units, anomaly_count
FROM gold_oee
ORDER BY oee ASC;
"""

OEE_BY_LINE = """
SELECT machine_type AS line,
       ROUND(AVG(oee), 3)          AS avg_oee,
       SUM(total_units)            AS units,
       SUM(defective_units)        AS defects,
       SUM(anomaly_count)          AS anomalies
FROM gold_oee
GROUP BY machine_type
ORDER BY avg_oee DESC;
"""

TOP_ANOMALIES = """
SELECT machine_id, machine_type, shift, event_ts,
       temperature_c, vibration_mm_s, power_kw, anomaly_score
FROM silver_validated
WHERE is_anomaly = TRUE
ORDER BY anomaly_score ASC
LIMIT 10;
"""

WORST_MACHINES = """
SELECT machine_id, machine_type, oee, anomaly_count
FROM gold_oee
ORDER BY oee ASC
LIMIT 5;
"""
