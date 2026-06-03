"""
DuckDB Lakehouse store (Lake Storage + OLAP Engine layers).

DuckDB is an embedded, in-process OLAP engine. Here it plays two roles from the
architecture diagram at once:

  * Lake Storage  -> persists the Bronze / Silver / Gold medallion tables
  * OLAP Engine   -> answers analyst SQL in sub-second time

A single .duckdb file is the prototype's stand-in for Parquet files on GCS.
"""

import os
import duckdb

from src.iceberg.schemas import ALL_SCHEMAS

DEFAULT_DB_PATH = os.path.join("data", "lakehouse.duckdb")


def connect(db_path: str = DEFAULT_DB_PATH):
    """Open (and lazily create) the lakehouse DuckDB file."""
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    return duckdb.connect(db_path)


def init_lakehouse(con):
    """Create the medallion tables if they do not yet exist."""
    for ddl in ALL_SCHEMAS:
        con.execute(ddl)


def reset_lakehouse(con):
    """Drop all tables for a clean re-run of the pipeline."""
    for table in ["bronze_raw", "silver_validated", "gold_oee", "dead_letter"]:
        con.execute(f"DROP TABLE IF EXISTS {table}")
    init_lakehouse(con)


def insert_dataframe(con, table: str, df):
    """Bulk-insert a pandas DataFrame into a lakehouse table."""
    if df is None or len(df) == 0:
        return
    con.register("_staging_df", df)
    con.execute(f"INSERT INTO {table} SELECT * FROM _staging_df")
    con.unregister("_staging_df")


def table_count(con, table: str) -> int:
    return con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
