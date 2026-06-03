"""
Lakehouse table schemas & partition specification.

The production design uses Apache Iceberg tables on GCS with a Bronze/Silver/Gold
(medallion) layout and hidden partitioning by machine / shift / date. In this
prototype the same medallion model is materialised as DuckDB tables, but the
schema and partition contract lives here so it mirrors the Iceberg DDL.
"""

# Bronze: raw MQTT payloads exactly as received (audit / replay source)
BRONZE_SCHEMA = """
CREATE TABLE IF NOT EXISTS bronze_raw (
    machine_id       VARCHAR,
    machine_type     VARCHAR,
    shift            VARCHAR,
    event_ts         TIMESTAMP,
    temperature_c    DOUBLE,
    vibration_mm_s   DOUBLE,
    spindle_rpm      INTEGER,
    power_kw         DOUBLE,
    units_produced   INTEGER,
    units_defective  INTEGER,
    planned_runtime_s INTEGER,
    actual_runtime_s  INTEGER,
    ingest_ts        TIMESTAMP
);
"""

# Silver: validated + enriched (anomaly score attached, bad rows removed)
SILVER_SCHEMA = """
CREATE TABLE IF NOT EXISTS silver_validated (
    machine_id       VARCHAR,
    machine_type     VARCHAR,
    shift            VARCHAR,
    event_ts         TIMESTAMP,
    event_date       DATE,
    temperature_c    DOUBLE,
    vibration_mm_s   DOUBLE,
    spindle_rpm      INTEGER,
    power_kw         DOUBLE,
    units_produced   INTEGER,
    units_defective  INTEGER,
    planned_runtime_s INTEGER,
    actual_runtime_s  INTEGER,
    anomaly_score    DOUBLE,
    is_anomaly       BOOLEAN
);
"""

# Gold: aggregated OEE metrics, partitioned by machine / shift / date
GOLD_SCHEMA = """
CREATE TABLE IF NOT EXISTS gold_oee (
    machine_id    VARCHAR,
    machine_type  VARCHAR,
    shift         VARCHAR,
    event_date    DATE,
    availability  DOUBLE,
    performance   DOUBLE,
    quality       DOUBLE,
    oee           DOUBLE,
    total_units   INTEGER,
    defective_units INTEGER,
    anomaly_count INTEGER
);
"""

# Dead-letter table for schema-invalid messages (exactly-once / DLQ semantics)
DLQ_SCHEMA = """
CREATE TABLE IF NOT EXISTS dead_letter (
    raw_payload VARCHAR,
    reason      VARCHAR,
    ingest_ts   TIMESTAMP
);
"""

# Hidden-partition contract (mirrors Iceberg PARTITIONED BY spec)
PARTITION_SPEC = ["machine_id", "shift", "event_date"]

ALL_SCHEMAS = [BRONZE_SCHEMA, SILVER_SCHEMA, GOLD_SCHEMA, DLQ_SCHEMA]
