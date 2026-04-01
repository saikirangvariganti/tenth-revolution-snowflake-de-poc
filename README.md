# tenth-revolution-snowflake-de-poc

Multi-cloud Snowflake ELT platform demonstrating production-grade data engineering patterns for the Tenth Revolution Group Snowflake Data Engineer role.

## What This Demonstrates

| Capability | Implementation |
|---|---|
| Snowflake ELT | External stages (S3/Blob/GCS), Streams, Tasks, dynamic tables |
| dbt Labs | Staging/mart layers, incremental models, SCD Type 2 snapshots, generic tests |
| Snowpipe | Auto-ingest from S3 SQS notification, pipe monitoring |
| Python data quality | 200+ validation checks — completeness, uniqueness, validity, referential integrity |
| Airflow orchestration | DAG with Snowflake operators, SLA monitoring, retry policies |
| Terraform | Snowflake database/schema/warehouse/stage provisioning + RBAC role hierarchy |
| Multi-cloud | AWS S3, Azure Blob, GCP GCS external stage configs |

## Architecture

```
S3 / Azure Blob / GCS
        │
   Snowpipe (auto-ingest)
        │
   RAW layer (VARIANT → typed)
        │
   dbt staging models (stg_*)
        │
   dbt mart models (dim_* / fact_*)
        │
   Analytics / BI (Tableau / Power BI)
```

## Project Structure

```
├── dbt_project/          # dbt transformations (staging, mart, snapshots, tests)
├── snowpipe/             # Snowpipe setup SQL + S3 notification trigger
├── data_quality/         # Python validation framework (200+ checks)
├── airflow/dags/         # Airflow DAG for end-to-end orchestration
├── terraform/            # Snowflake infrastructure + RBAC as code
└── tests/                # pytest unit tests for data quality framework
```

## Quick Start

```bash
pip install -r requirements.txt
pytest tests/ -v
```

## Tech Stack

- **Snowflake** — ELT · Streams · Tasks · Snowpipe · RBAC · Query Tuning
- **dbt Labs** — Staging/mart layers · Incremental · Snapshots · Tests
- **Python 3.11** — Data quality framework · API ingestion · Schema validation
- **Apache Airflow** — DAG orchestration · SLA alerting
- **Terraform** — Snowflake IaC · RBAC role hierarchy
- **AWS S3 · Azure Blob · GCP GCS** — Multi-cloud external stages
