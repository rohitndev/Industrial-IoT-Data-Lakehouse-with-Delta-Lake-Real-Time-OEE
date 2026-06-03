# Dashboards

The production design serves OEE and anomaly views through **Looker Studio** and
**Grafana**. In this prototype the same data is served as JSON by the FastAPI
service in `src/api/main.py`, so any BI tool or frontend can consume it.

| Endpoint            | Equivalent dashboard panel           |
|---------------------|--------------------------------------|
| `/oee/plant`        | Plant-wide OEE gauge                 |
| `/oee/by-line`      | OEE by line bar chart                |
| `/oee/by-machine`   | Machine OEE leaderboard table        |
| `/anomalies`        | Grafana anomaly timeline             |

To build a real Grafana dashboard, point Grafana at the InfluxDB container in
`docker/docker-compose.yml` and import a dashboard JSON here.
