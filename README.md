# AWS E-commerce Data Pipeline

An end-to-end AWS data engineering project: a daily batch pipeline that
lands raw e-commerce data in S3, cleans it with AWS Glue (PySpark), stores
curated Apache Iceberg tables queried with Athena, and is orchestrated by
Apache Airflow running in Docker on EC2.

```
Data generator ──> S3 raw/ ──> Glue job 1 ──> S3 processed/ ──> Glue job 2 ──> S3 curated/ (Iceberg)
 (Python)          JSON, CSV   (PySpark)      Parquet           (MERGE, SCD2)        │
                                                                                     ▼
        Airflow (Docker on EC2) schedules every step  ───────────────>  Athena SQL: quality checks + analytics
```

![Architecture](docs/architecture.png)

**Step-by-step build guide:** [`docs/guide.html`](docs/guide.html): an interactive, click-by-click guide. Download it and open it in a browser, or use the shared link from your instructor.

## Features

- Medallion layers: raw, processed (Parquet), curated (Iceberg star schema)
- Messy source data: duplicates, late-arriving orders, status updates, invalid records
- Bad records quarantined in `processed/_rejected/` with a reason
- Iceberg `MERGE INTO` upserts for `fact_orders`
- SCD Type 2 `dim_customers`, SCD Type 1 `dim_products`
- Idempotent jobs: safe retries and backfills
- Data quality gate in Airflow using Athena
- IAM roles only, no access keys

## Repository layout

| Path | What it is |
| --- | --- |
| `data_generator/generate_data.py` | Simulated source system: daily orders, customers, products |
| `glue_jobs/raw_to_processed.py` | Glue job 1: schema, validation, de-duplication, Parquet |
| `glue_jobs/processed_to_curated.py` | Glue job 2: Iceberg MERGE, SCD2, daily aggregate |
| `sql/` | Athena SQL, run in order: explore raw, processed tables, Iceberg tables, analytics, Iceberg features |
| `iam/` | Trust and permission policies for the Glue and EC2 roles |
| `infra/ec2_user_data.sh` | Installs Docker and Docker Compose on Amazon Linux 2023 |
| `infra/create_glue_jobs.sh` | CLI alternative to creating the Glue jobs in the console |
| `infra/cleanup.sh` | Deletes all project resources |
| `airflow/` | Docker Compose for Airflow 2.10 and the `ecom_daily_pipeline` DAG |

## Quick start

The full step-by-step guide (console clicks included) is in the session
document shared by the instructor. In short:

1. Create the S3 bucket, the `ecom-glue-service-role` IAM role and the Glue databases.
2. Generate raw data: `python3 data_generator/generate_data.py --start-date 2026-12-01 --end-date 2026-12-03 --bucket YOUR_BUCKET_NAME`
3. Crawl `raw/` with a Glue crawler, explore with `sql/01_explore_raw.sql`.
4. Create the Glue jobs (`bash infra/create_glue_jobs.sh YOUR_BUCKET_NAME`) and the tables in `sql/02` and `sql/03`.
5. Run the jobs for each date, then query with `sql/04` and `sql/05`.
6. Launch EC2 with `ecom-airflow-ec2-role`, run Airflow from `airflow/`, trigger `ecom_daily_pipeline`.

Replace every `YOUR_BUCKET_NAME` with your bucket name.

## Cost

Run in `us-east-1`. Glue runs cost a few cents each (2 G.1X workers, about 2 minutes).
EC2 t3.large is about $0.08 per hour: stop it between sessions and run
`infra/cleanup.sh` when finished.
