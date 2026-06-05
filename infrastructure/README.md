# Infrastructure (Terraform sketch)

In the full Industrial IoT Data Lakehouse architecture this folder holds the Terraform that provisions
the GCP side of the lakehouse:

| Resource            | Purpose                                            |
|---------------------|----------------------------------------------------|
| `google_pubsub_topic`        | One topic per machine line (event backbone)         |
| `google_storage_bucket`      | GCS bucket for Bronze/Silver/Gold Parquet (Iceberg) |
| `google_dataflow_job`        | Apache Beam streaming template                      |
| Apache Atlas (on GCE/GKE)    | Metadata catalog + column-level lineage             |

For the **college prototype** none of this cloud infrastructure is required —
DuckDB replaces GCS + Dataflow + Iceberg and runs entirely on your laptop.
The Terraform here is kept as a reference deployment target only.
