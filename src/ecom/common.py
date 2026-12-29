"""
Shared helpers for every pipeline task (one Databricks job, six tasks).

Every task is a plain Python file run by Databricks (spark_python_task) with the
same arguments:

    --catalog       Unity Catalog catalog, e.g. ecom_dev   (locally: spark_catalog)
    --landing-root  where the generator wrote the files, e.g. s3://ecom-landing-dev-4821
    --ingest-date   the delivery day to process, YYYY-MM-DD
    --run-id        the Databricks job run id ({{job.run_id}}), ties all ops rows together

Written for Databricks serverless, which runs Spark through Spark Connect: no
sparkContext, no RDDs, no .cache(). Everything here is DataFrame or SQL.
"""

import argparse
import json
import os
import uuid
from datetime import date, datetime, timedelta

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

ON_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ
LAYERS = ("bronze", "silver", "gold", "ops")
DATASETS = ["orders", "payments", "shipments", "returns", "clickstream",
            "customers", "products", "coupons", "fx_rates", "inventory"]
JSON_DATASETS = {"orders", "payments", "returns", "clickstream"}


class BlockingCheckFailed(Exception):
    """A BLOCK-severity check failed: the run must stop and nothing may be published."""


class Ctx:
    """Everything a task needs: spark, the catalog, the day, the run id."""

    def __init__(self, spark: SparkSession, catalog: str, landing_root: str, ingest_date: str,
                 run_id: str, options: dict = None):
        self.spark = spark
        self.catalog = catalog
        self.landing = landing_root.rstrip("/")
        self.ds = ingest_date
        self.d = datetime.strptime(ingest_date, "%Y-%m-%d").date()
        self.run_id = str(run_id)
        self.options = options or {}

    # names -----------------------------------------------------------------
    def t(self, layer: str, name: str) -> str:
        return f"{self.catalog}.{layer}.{name}"

    def landing_path(self, dataset: str) -> str:
        return f"{self.landing}/landing/{dataset}"

    def day_path(self, dataset: str) -> str:
        return f"{self.landing_path(dataset)}/ingest_date={self.ds}"

    def manifest_path(self) -> str:
        return f"{self.landing}/control/manifests/ingest_date={self.ds}/manifest.json"

    def checkpoint(self, name: str) -> str:
        if ON_DATABRICKS:
            return f"/Volumes/{self.catalog}/ops/checkpoints/{name}"
        return os.path.join(self.options.get("local_state", "/tmp/ecom_state"), "checkpoints", name)

    # tables -----------------------------------------------------------------
    def exists(self, table: str) -> bool:
        return self.spark.catalog.tableExists(table)

    def version(self, table: str):
        if not self.exists(table):
            return None
        return self.spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"]

    def sql(self, text: str) -> DataFrame:
        return self.spark.sql(text)

    @classmethod
    def from_args(cls, argv=None, extra=None):
        p = argparse.ArgumentParser()
        p.add_argument("--catalog", required=True)
        p.add_argument("--landing-root", required=True)
        p.add_argument("--ingest-date", required=True)
        p.add_argument("--run-id", default="")
        p.add_argument("--allow-mass-delete", default="false")
        for name, default in (extra or {}).items():
            p.add_argument(name, default=default)
        a, _ = p.parse_known_args(argv)
        spark = get_spark()
        run_id = a.run_id if a.run_id and "{{" not in a.run_id else f"local-{uuid.uuid4().hex[:8]}"
        opts = {k: v for k, v in vars(a).items() if k not in ("catalog", "landing_root", "ingest_date", "run_id")}
        return cls(spark, a.catalog, a.landing_root, a.ingest_date, run_id, opts)


def get_spark() -> SparkSession:
    active = SparkSession.getActiveSession()
    if active is not None:
        return active
    if ON_DATABRICKS:
        return SparkSession.builder.getOrCreate()
    from delta import configure_spark_with_delta_pip   # local runs only
    builder = (SparkSession.builder.master("local[4]").appName("ecom-local")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.driver.memory", os.environ.get("ECOM_DRIVER_MEMORY", "6g"))
               .config("spark.sql.shuffle.partitions", "16")
               .config("spark.sql.ansi.enabled", "true")       # behave like Databricks serverless
               .config("spark.sql.warehouse.dir", os.environ.get("ECOM_WAREHOUSE", "/tmp/ecom_warehouse"))
               .config("spark.hadoop.javax.jdo.option.ConnectionURL",          # local table catalog kept on disk
                       "jdbc:derby:;databaseName=" + os.environ.get("ECOM_WAREHOUSE", "/tmp/ecom_warehouse")
                       + "_metastore;create=true")
               .enableHiveSupport()
               .config("spark.ui.enabled", "false"))
    return configure_spark_with_delta_pip(builder).getOrCreate()


def start(ctx: Ctx) -> None:
    """Common set-up at the start of every task."""
    ctx.spark.conf.set("spark.sql.session.timeZone", "UTC")
    if not ON_DATABRICKS:   # on Databricks, Terraform creates the schemas
        for layer in LAYERS:
            ctx.sql(f"CREATE SCHEMA IF NOT EXISTS {ctx.catalog}.{layer}")


# --------------------------------------------------------------------------
# Writing
# --------------------------------------------------------------------------
def replace_where(ctx: Ctx, df: DataFrame, table: str, condition: str, cluster_by=None) -> None:
    """Idempotent write: replace only the rows matching `condition` (e.g. one day).
    Creates the table on first use. Re-running gives the same result."""
    if not ctx.exists(table):
        df.write.format("delta").saveAsTable(table)
        if cluster_by and ON_DATABRICKS:
            ctx.sql(f"ALTER TABLE {table} CLUSTER BY ({', '.join(cluster_by)})")
        return
    (df.write.format("delta").mode("overwrite")
       .option("replaceWhere", condition).option("mergeSchema", "true").saveAsTable(table))


def overwrite(ctx: Ctx, df: DataFrame, table: str) -> None:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)


def append(ctx: Ctx, df: DataFrame, table: str) -> None:
    df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(table)


def merge(ctx: Ctx, source: DataFrame, table: str, on: str, matched: str, not_matched: str,
          cluster_by=None) -> None:
    """MERGE a source DataFrame into a Delta table, creating it from the source on first use."""
    if not ctx.exists(table):
        source.write.format("delta").saveAsTable(table)
        if cluster_by and ON_DATABRICKS:
            ctx.sql(f"ALTER TABLE {table} CLUSTER BY ({', '.join(cluster_by)})")
        return
    view = f"src_{table.split('.')[-1]}_{uuid.uuid4().hex[:6]}"
    source.createOrReplaceTempView(view)
    ctx.sql(f"MERGE INTO {table} t USING {view} s ON {on} {matched} {not_matched}")


# --------------------------------------------------------------------------
# Hashes, files, manifest
# --------------------------------------------------------------------------
def row_hash(*cols: str) -> Column:
    """md5 of the given columns in a fixed order. NULL and '' stay different; '||' separates."""
    parts = [F.coalesce(F.trim(F.col(c).cast("string")), F.lit("~NULL~")) for c in cols]
    return F.md5(F.concat_ws("||", *parts))


def read_manifest(ctx: Ctx) -> dict:
    df = ctx.spark.read.text(ctx.manifest_path(), wholetext=True)
    return json.loads(df.first()[0])


def list_files(ctx: Ctx, path: str) -> list:
    """Data files under a folder (Unity Catalog LIST on Databricks, os.listdir locally)."""
    if ON_DATABRICKS:
        rows = ctx.sql(f"LIST '{path}'").collect()
        return [r["path"] for r in rows if not r["name"].startswith(("_", "."))]
    local = path.replace("file:", "")
    if not os.path.isdir(local):
        return []
    return ["file:" + os.path.join(local, f) for f in sorted(os.listdir(local))
            if not f.startswith(("_", ".")) and not f.endswith(".crc")]


def ts_col(c: str) -> Column:
    """ISO text such as 2026-12-10T03:46:55Z -> timestamp (UTC)."""
    return F.to_timestamp(F.col(c), "yyyy-MM-dd'T'HH:mm:ss'Z'")


# --------------------------------------------------------------------------
# ops tables: dq results, reconciliation, run state
# --------------------------------------------------------------------------
def record_checks(ctx: Ctx, rows: list) -> None:
    """rows: dicts with layer, table, check, rows_checked, rows_failed, severity, passed, detail."""
    if not rows:
        return
    now = datetime.utcnow()
    data = [(ctx.run_id, ctx.ds, r["layer"], r["table"], r["check"], int(r.get("rows_checked") or 0),
             int(r.get("rows_failed") or 0), r["severity"], bool(r["passed"]), str(r.get("detail", "")), now)
            for r in rows]
    df = ctx.spark.createDataFrame(data, "run_id string, ingest_date string, layer string, table_name string, "
                                         "check_name string, rows_checked long, rows_failed long, severity string, "
                                         "passed boolean, detail string, checked_at timestamp")
    append(ctx, df, ctx.t("ops", "dq_results"))


def record_recon(ctx: Ctx, rows: list) -> None:
    """rows: dicts with check_id, description, expected, actual, tolerance."""
    if not rows:
        return
    now = datetime.utcnow()
    data = []
    for r in rows:
        exp, act, tol = float(r["expected"]), float(r["actual"]), float(r.get("tolerance", 0))
        data.append((ctx.run_id, ctx.ds, r["check_id"], r["description"], exp, act, round(act - exp, 2),
                     abs(act - exp) <= tol, now))
    df = ctx.spark.createDataFrame(data, "run_id string, ingest_date string, check_id string, description string, "
                                         "expected double, actual double, difference double, passed boolean, "
                                         "checked_at timestamp")
    append(ctx, df, ctx.t("ops", "reconciliation"))


def failed_blocks(rows: list) -> list:
    return [r for r in rows if r["severity"] == "BLOCK" and not r["passed"]]


def save_state(ctx: Ctx, key: str, value) -> None:
    """Small key/value facts about a run (gold table versions before the run, counts)."""
    df = ctx.spark.createDataFrame([(ctx.run_id, ctx.ds, key, json.dumps(value), datetime.utcnow())],
                                   "run_id string, ingest_date string, key string, value string, saved_at timestamp")
    append(ctx, df, ctx.t("ops", "run_state"))


def load_state(ctx: Ctx, key: str):
    table = ctx.t("ops", "run_state")
    if not ctx.exists(table):
        return None
    row = (ctx.spark.table(table).where((F.col("run_id") == ctx.run_id) & (F.col("key") == key))
           .orderBy(F.col("saved_at").desc()).first())
    return json.loads(row["value"]) if row else None


def days_before(d: date, n: int) -> date:
    return d - timedelta(days=n)
