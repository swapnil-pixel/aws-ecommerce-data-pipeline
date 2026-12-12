# AWS E-commerce Data Pipeline

An end-to-end AWS data engineering project: a daily batch pipeline that
lands raw e-commerce data in S3, cleans it with AWS Glue (PySpark), stores
curated Apache Iceberg tables queried with Athena, and is orchestrated by
Apache Airflow running in Docker on EC2.

```
 Developer ──git push──▶ GitHub Actions (CI/CD) ──▶ s3://BUCKET/scripts/   Glue scripts, DAGs, Lambda zip
                                               ├──▶ Glue job definitions (created/updated from code)
                                               └──▶ Lambda code

 Source delivery (simulated: you run a Lambda by hand) ──▶ S3 raw/ + control/manifests/…/manifest.json
                                                                                     │
 Airflow on EC2:  S3 sensor (manifest) ──▶ Glue job 1 ──▶ Glue job 2 (Iceberg) ──▶ Athena quality checks
                                           raw → processed     processed → curated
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
- CI/CD with GitHub Actions: tests, then deploys Glue scripts, Glue job definitions, Lambda code and DAGs
- Event-driven start: an Airflow S3 sensor waits for the source delivery's manifest file
- IAM roles everywhere, GitHub logs in with OIDC: no access keys anywhere

## Repository layout

| Path | What it is |
| --- | --- |
| `data_generator/generate_data.py` | Simulated source system: daily orders, customers, products, plus a manifest |
| `data_generator/lambda_function.py` | Test data simulator as a Lambda; run by hand, not part of the pipeline |
| `glue_jobs/raw_to_processed.py` | Glue job 1: schema, validation, de-duplication, Parquet |
| `glue_jobs/processed_to_curated.py` | Glue job 2: Iceberg MERGE, SCD2, daily aggregate |
| `sql/` | Athena SQL, run in order: explore raw, processed tables, Iceberg tables, analytics, Iceberg features |
| `iam/` | Permission policies for the Glue, Lambda, EC2 and GitHub deploy roles |
| `infra/deploy_glue_jobs.py` | Glue job definitions as code; CI/CD creates or updates the jobs |
| `infra/ec2_user_data.sh` | Bootstraps the Airflow server: Docker, files from S3, `.env`, start |
| `airflow/` | Docker Compose for Airflow 2.10 (+ S3 DAG sync) and the `ecom_daily_pipeline` DAG |
| `.github/workflows/deploy.yml` | CI/CD pipeline: test, then deploy to AWS on every push to `master` |

## How it is deployed

| You change | Push to `master`, then CI/CD | Live in AWS |
| --- | --- | --- |
| `glue_jobs/*.py` | uploads to `s3://BUCKET/scripts/glue_jobs/` | next Glue run |
| `infra/deploy_glue_jobs.py` | updates the Glue job definitions | next Glue run |
| `data_generator/*.py` | updates Lambda `ecom-source-data-generator` | next export |
| `airflow/dags/*.py` | uploads to `s3://BUCKET/scripts/airflow/dags/` | within 60 s (dag-sync on EC2) |

One-time setup (console): S3 bucket, IAM roles, GitHub OIDC provider, Lambda (test data simulator),
Glue databases and crawler, Athena tables (`sql/02`, `sql/03`), EC2 with `infra/ec2_user_data.sh`.
GitHub repository variables: `AWS_DEPLOY_ROLE_ARN`, `ECOM_BUCKET`.

## Cost

Run in `ap-southeast-2`. Glue runs cost a few cents each (2 G.1X workers, about 2 minutes).
Lambda is free at this volume.
EC2 t3.large is about $0.08 per hour: stop it between sessions, and delete the resources when finished.
