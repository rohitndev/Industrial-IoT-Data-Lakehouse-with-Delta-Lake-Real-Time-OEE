"""
OEE & Anomaly REST API (Dashboard / serving layer).

A small FastAPI service that exposes the Gold OEE metrics and Silver anomaly
feed over HTTP. It stands in for the Looker Studio / Grafana dashboards in the
architecture diagram - any BI tool or frontend can consume these JSON endpoints.

Run:
    uvicorn src.api.main:app --reload
Then open:
    http://127.0.0.1:8000/docs        (interactive Swagger UI)
"""

from fastapi import FastAPI, HTTPException

from src.duckdb.lakehouse import connect
from src.duckdb import queries

app = FastAPI(
    title="DE-02 Industrial IoT Lakehouse API",
    description="Real-time OEE analytics and anomaly alerts served from DuckDB.",
    version="1.0.0",
)


def _query(sql: str):
    """Run a read-only query and return a list of dict rows."""
    con = connect()
    try:
        df = con.execute(sql).fetchdf()
    finally:
        con.close()
    # JSON-safe records (dates/timestamps -> strings)
    return df.astype(object).where(df.notna(), None).to_dict(orient="records")


@app.get("/", tags=["meta"])
def root():
    return {
        "service": "DE-02 Industrial IoT Lakehouse",
        "endpoints": [
            "/health",
            "/oee/plant",
            "/oee/by-line",
            "/oee/by-machine",
            "/anomalies",
            "/machines/{machine_id}",
        ],
        "docs": "/docs",
    }


@app.get("/health", tags=["meta"])
def health():
    try:
        _query("SELECT 1 AS ok;")
        return {"status": "healthy", "lakehouse": "connected"}
    except Exception as exc:  # pragma: no cover
        raise HTTPException(status_code=503, detail=str(exc))


@app.get("/oee/plant", tags=["oee"])
def plant_oee():
    """Plant-wide average OEE and its three factors."""
    rows = _query(queries.PLANT_OEE)
    return rows[0] if rows else {}


@app.get("/oee/by-line", tags=["oee"])
def oee_by_line():
    """Average OEE grouped by production line (CNC / HVAC / Conveyor)."""
    return _query(queries.OEE_BY_LINE)


@app.get("/oee/by-machine", tags=["oee"])
def oee_by_machine():
    """Per-machine OEE, ascending (lowest performers first)."""
    return _query(queries.OEE_BY_MACHINE)


@app.get("/anomalies", tags=["anomalies"])
def anomalies():
    """Top anomaly readings flagged by the Isolation Forest."""
    return _query(queries.TOP_ANOMALIES)


@app.get("/machines/{machine_id}", tags=["oee"])
def machine_detail(machine_id: str):
    """OEE + anomaly count for a single machine."""
    safe_id = machine_id.replace("'", "''")
    rows = _query(
        f"SELECT * FROM gold_oee WHERE machine_id = '{safe_id}';"
    )
    if not rows:
        raise HTTPException(status_code=404, detail=f"machine {machine_id} not found")
    return rows
