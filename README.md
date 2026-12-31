# E-commerce data platform v2 (AWS + Databricks)

A daily batch lakehouse: a PySpark generator writes 10 raw e-commerce datasets to S3, a
6-task Databricks serverless job turns them into bronze, silver and gold Delta tables in
Unity Catalog (with md5-based CDC, SCD Type 2 and Type 1 history, marts and data checks),
and Airflow on EC2 starts everything. Terraform builds the cloud set-up, a Databricks Asset
Bundle deploys the jobs, and GitHub Actions ships the Airflow DAGs to S3.

```
 git push ──▶ GitHub Actions ──▶ s3://BUCKET/scripts/airflow/ ──(every 30 s)──▶ Airflow on EC2
                                                                                  │ starts
 Databricks job "generate" ──▶ s3://BUCKET/landing/<dataset>/ingest_date=D/       ▼
                               s3://BUCKET/control/manifests/…      Databricks job "daily pipeline"
                                                                    1 ingest ─▶ 2 silver ─▶ 3 cdc
                                                                    ─▶ 4 gold ─▶ 5 marts ─▶ 6 dq
                                                                    tables in Unity Catalog ecom_dev
```

**Documentation site:** https://swapnil-pixel.github.io/aws-ecommerce-data-pipeline/
(how the project works, architecture, data model, one guide per Python file, and the
from-scratch setup guides for Windows and Mac).

## What is in the repo

| Folder | What it holds |
|---|---|
| `generator/` | `bulk_generate_spark.py`: the shop simulator (10 datasets per day + a manifest; `--demo true` = about 100 customers with every CDC case) |
| `src/ecom/` | The 6 pipeline tasks: `ingest`, `silver`, `cdc`, `gold`, `marts`, `dq`, plus `common` helpers |
| `resources/jobs.yml`, `databricks.yml` | Asset Bundle: the two Databricks jobs (`ecom_generate_source_data_dev`, `ecom_daily_pipeline_dev`) |
| `infra/terraform/` | S3 bucket, IAM roles, SNS alerts, GitHub deploy role, Unity Catalog catalog, schemas and volume |
| `infra/ec2_user_data.sh` | First-boot script that installs Docker and starts Airflow on the EC2 |
| `airflow/` | `docker-compose.yml` (Airflow 2.10.5 + the 30-second DAG sync from S3) and the DAGs: `ecom_v2_end_to_end` (one click), `ecom_v2_daily_pipeline`, `ecom_v2_backfill` |
| `.github/workflows/deploy.yml` | Checks the Python code, then uploads `airflow/` to S3 (needs the repo variables `V2_AWS_DEPLOY_ROLE_ARN` and `V2_ECOM_BUCKET`) |
| `tools/` | `run_local.py` (run the pipeline on your laptop), `dbsql.py` (SQL from the terminal), `reset_dev.py` (wipe the dev data to start again) |
| `sql/v2_cdc_checks.sql` | Independent recount of the CDC changes and SCD2 rules |
| `tests/` | Unit tests for the generator (`pytest`, needs local PySpark) |
| `docs/` | The documentation site (GitHub Pages) and the scripts that build some of its pages |

## Set it up

Follow the setup guide for your computer; every command is explained:

- Windows: https://swapnil-pixel.github.io/aws-ecommerce-data-pipeline/setup-guide/index.html
- Mac: https://swapnil-pixel.github.io/aws-ecommerce-data-pipeline/setup-guide-mac/index.html

In short: install Git, AWS CLI, Terraform, Databricks CLI and Python → `terraform apply` in
`infra/terraform` → `databricks bundle deploy -t dev --var landing_root=s3://<bucket>` → set the
two GitHub repository variables and run the workflow → launch the Airflow EC2 with
`infra/ec2_user_data.sh` → add the `databricks_default` connection → trigger
`ecom_v2_end_to_end` in Airflow.

## Version 1

The beginner version (AWS Glue, Apache Iceberg, Athena, Lambda) is on the `master` branch and
the tag `v1-beginner`. Its files are still in this branch but are **not used by v2**:
`glue_jobs/`, `data_generator/`, `iam/`, `sql/01_*` to `sql/05_*`, `infra/deploy_glue_jobs.py`,
`infra/airflow_tunnel.sh`, `infra/check_regions.sh`, `airflow/dags/ecom_daily_pipeline.py`, and
the v1 pages in `docs/` (`guide.html`, `build-along.html`, `quick-build.html`,
`project-explained.html`, `code-walkthrough.html`, `architecture.html`).
