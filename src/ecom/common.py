"""
Shared helpers used by all six pipeline tasks.

Every task is a plain Python file that Databricks runs (spark_python_task) with the
same arguments:

    --catalog            Unity Catalog catalog, e.g. ecom_dev   (locally: spark_catalog)
    --landing-root       where the generator wrote the files, e.g. s3://ecom-landing-dev-4821
    --ingest-date        the delivery day to process, YYYY-MM-DD
    --run-id             the Databricks job run id ({{job.run_id}}): ties all ops rows of one run together
    --allow-mass-delete  "true" lets the CDC task delete more than 2% of a dimension (default "false")

Written for Databricks serverless, which runs Spark through Spark Connect: no
sparkContext, no RDDs, no .cache(). Everything here is DataFrame or SQL.
"""

import argparse
import json
import os
import uuid
from datetime import datetime

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

# Databricks sets this environment variable on its machines; on a laptop it is missing.
# We use it to choose "Databricks way" or "local way" in a few places.
ON_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ

# The 10 datasets the shop delivers every day (one folder and one bronze table each)
DATASETS = ["orders", "payments", "shipments", "returns", "clickstream",
            "customers", "products", "coupons", "fx_rates", "inventory"]
JSON_DATASETS = ["orders", "payments", "returns", "clickstream"]      # the other 6 are CSV


class BlockingCheckFailed(Exception):
    """Raised when a BLOCK check fails: the task stops, so later tasks never run."""


class Ctx:
    """The run's settings in one object: spark, catalog, landing folder, the day, the run id.
    Every function gets `ctx` so it knows where to read and write."""

    def __init__(self, spark: SparkSession, catalog: str, landing_root: str, ingest_date: str,
                 run_id: str, options: dict = None):
        """Store the settings. Called once per task by ctx_from_args()."""
        self.spark = spark
        self.catalog = catalog                                   # ecom_dev
        self.landing = landing_root.rstrip("/")                  # s3://ecom-landing-dev-4821 (no "/" at the end)
        self.ds = ingest_date                                    # "2026-12-10" (text, for SQL and file paths)
        self.d = datetime.strptime(ingest_date, "%Y-%m-%d").date()   # the same day as a date (for date maths)
        self.run_id = str(run_id)                                # the Databricks job run id
        self.options = options or {}                             # extra settings, e.g. allow_mass_delete

    def t(self, layer: str, name: str) -> str:
        """Full table name, e.g. t("gold", "dim_customer") -> ecom_dev.gold.dim_customer"""
        return f"{self.catalog}.{layer}.{name}"

    def landing_path(self, dataset: str) -> str:
        """Folder of one dataset, all days: s3://.../landing/orders"""
        return f"{self.landing}/landing/{dataset}"

    def day_path(self, dataset: str) -> str:
        """Folder of one dataset for today: s3://.../landing/orders/ingest_date=2026-12-10"""
        return f"{self.landing_path(dataset)}/ingest_date={self.ds}"

    def manifest_path(self) -> str:
        """Today's manifest: s3://.../control/manifests/ingest_date=2026-12-10/manifest.json"""
        return f"{self.landing}/control/manifests/ingest_date={self.ds}/manifest.json"

    def checkpoint(self, name: str) -> str:
        """Folder where Auto Loader remembers which files it has already loaded."""
        if ON_DATABRICKS:
            # a Unity Catalog volume: /Volumes/<catalog>/<schema>/<volume>/<folder>
            return f"/Volumes/{self.catalog}/ops/checkpoints/{name}"
        # on a laptop: a normal folder
        return os.path.join(self.options.get("local_state", "/tmp/ecom_state"), "checkpoints", name)

    def exists(self, table: str) -> bool:
        """True if the table has been created already."""
        return self.spark.catalog.tableExists(table)

    def version(self, table: str):
        """The table's latest Delta version number (None if the table does not exist).
        Every write to a Delta table creates a new version: 0, 1, 2, ..."""
        if not self.exists(table):
            return None
        # DESCRIBE HISTORY lists the versions, newest first; LIMIT 1 = the latest
        return self.spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"]

    def sql(self, text: str) -> DataFrame:
        """Run a SQL statement (short form of ctx.spark.sql)."""
        return self.spark.sql(text)


def ctx_from_args() -> Ctx:
    """Read the task arguments (see the top of this file) and build the Ctx."""
    # 1. describe the arguments we expect
    p = argparse.ArgumentParser()
    p.add_argument("--catalog", required=True)
    p.add_argument("--landing-root", required=True)
    p.add_argument("--ingest-date", required=True)
    p.add_argument("--run-id", default="")
    p.add_argument("--allow-mass-delete", default="false")
    # 2. read them (parse_known_args ignores any extra argument instead of failing)
    a, _ = p.parse_known_args()
    # 3. a run started by hand has no job run id: make one up, starting with "local-"
    run_id = a.run_id
    if run_id == "" or "{{" in run_id:
        run_id = f"local-{uuid.uuid4().hex[:8]}"
    return Ctx(get_spark(), a.catalog, a.landing_root, a.ingest_date, run_id,
               {"allow_mass_delete": a.allow_mass_delete})


def get_spark() -> SparkSession:
    """The Spark session: Databricks gives one; locally we start one with Delta Lake."""
    # already running (Databricks, or a test)? use it
    active = SparkSession.getActiveSession()
    if active is not None:
        return active
    if ON_DATABRICKS:
        return SparkSession.builder.getOrCreate()
    # local runs only: start Spark with the Delta Lake add-on
    from delta import configure_spark_with_delta_pip
    warehouse = os.environ.get("ECOM_WAREHOUSE", "/tmp/ecom_warehouse")      # where local tables are stored
    builder = (SparkSession.builder.master("local[4]").appName("ecom-local")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.driver.memory", os.environ.get("ECOM_DRIVER_MEMORY", "6g"))
               .config("spark.sql.shuffle.partitions", "16")      # small data: few partitions
               .config("spark.sql.ansi.enabled", "true")          # behave like Databricks serverless
               .config("spark.sql.warehouse.dir", warehouse)
               # keep the local table list on disk, so tables survive between runs
               .config("spark.hadoop.javax.jdo.option.ConnectionURL",
                       "jdbc:derby:;databaseName=" + warehouse + "_metastore;create=true")
               .enableHiveSupport()
               .config("spark.ui.enabled", "false"))
    return configure_spark_with_delta_pip(builder).getOrCreate()


def start(ctx: Ctx) -> None:
    """Set-up at the start of every task: UTC time; locally also create the 4 schemas."""
    # all timestamps are read and written in UTC, on every machine
    ctx.spark.conf.set("spark.sql.session.timeZone", "UTC")
    if not ON_DATABRICKS:   # on Databricks, Terraform creates the schemas
        for layer in ["bronze", "silver", "gold", "ops"]:
            ctx.sql(f"CREATE SCHEMA IF NOT EXISTS {ctx.catalog}.{layer}")


# --------------------------------------------------------------------------
# Reading
# --------------------------------------------------------------------------
def read_day(ctx: Ctx, layer: str, name: str, date_column: str = "ingest_date") -> DataFrame:
    """The rows of one table that belong to today's ingest date.
    Example: read_day(ctx, "silver", "orders") = SELECT * FROM silver.orders WHERE ingest_date = today"""
    today = F.lit(ctx.ds).cast("date")
    return ctx.spark.table(ctx.t(layer, name)).where(F.col(date_column) == today)


def ts_col(name: str) -> Column:
    """ISO text such as 2026-12-10T03:46:55Z -> timestamp (UTC). Bad text gives NULL."""
    return F.to_timestamp(F.col(name), "yyyy-MM-dd'T'HH:mm:ss'Z'")


def read_manifest(ctx: Ctx) -> dict:
    """The day's manifest.json as a Python dict."""
    # read the whole file as one text value, then turn the JSON text into a dict
    df = ctx.spark.read.text(ctx.manifest_path(), wholetext=True)
    return json.loads(df.first()[0])


def list_files(ctx: Ctx, path: str) -> list:
    """Data files in a folder (skips _SUCCESS, .crc and other marker files)."""
    files = []
    if ON_DATABRICKS:
        # LIST is Databricks SQL: it lists the files of a cloud folder
        for row in ctx.sql(f"LIST '{path}'").collect():
            if not row["name"].startswith(("_", ".")):
                files.append(row["path"])
        return files
    # on a laptop: a normal folder
    local = path.replace("file:", "")
    if not os.path.isdir(local):
        return files
    for name in sorted(os.listdir(local)):
        if not name.startswith(("_", ".")) and not name.endswith(".crc"):
            files.append("file:" + os.path.join(local, name))
    return files


# --------------------------------------------------------------------------
# Writing (all Delta tables)
# --------------------------------------------------------------------------
def create_table(ctx: Ctx, df: DataFrame, table: str, cluster_by: list = None) -> None:
    """First write of a table. cluster_by = liquid clustering columns (Databricks only):
    Databricks keeps rows with the same values of these columns close together, so
    queries that filter on them read fewer files."""
    df.write.format("delta").saveAsTable(table)
    if cluster_by and ON_DATABRICKS:
        ctx.sql(f"ALTER TABLE {table} CLUSTER BY ({', '.join(cluster_by)})")


def replace_where(ctx: Ctx, df: DataFrame, table: str, condition: str, cluster_by: list = None) -> None:
    """Replace only the rows that match `condition` (e.g. ingest_date = today) with df.
    Running it twice gives the same result: this is what makes a re-run safe (idempotent)."""
    # first time: the table does not exist yet, so create it
    if not ctx.exists(table):
        create_table(ctx, df, table, cluster_by)
        return
    # later: delete the rows matching the condition and write df in their place, in one step
    (df.write.format("delta").mode("overwrite")
       .option("replaceWhere", condition)
       .option("mergeSchema", "true")          # a new column is added to the table
       .saveAsTable(table))


def overwrite(ctx: Ctx, df: DataFrame, table: str) -> None:
    """Replace the whole table (data and columns)."""
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)


def append(ctx: Ctx, df: DataFrame, table: str) -> None:
    """Add rows at the end of the table (used for logs in the ops schema)."""
    df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(table)


def merge(ctx: Ctx, source: DataFrame, table: str, on: str, matched: str, not_matched: str,
          cluster_by: list = None) -> None:
    """MERGE source INTO table (t = target, s = source). On the first run the table does
    not exist yet, so it is simply created from the source.
    on          = how rows are matched,          e.g. t.order_id = s.order_id
    matched     = what to do when a row exists,  e.g. WHEN MATCHED THEN UPDATE SET ...
    not_matched = what to do when it is new,     e.g. WHEN NOT MATCHED THEN INSERT ..."""
    if not ctx.exists(table):
        create_table(ctx, source, table, cluster_by)
        return
    # SQL can only see the DataFrame if it has a name: register it as a temporary view
    view = "src_" + table.split(".")[-1] + "_" + uuid.uuid4().hex[:6]
    source.createOrReplaceTempView(view)
    ctx.sql(f"MERGE INTO {table} t USING {view} s ON {on} {matched} {not_matched}")


# --------------------------------------------------------------------------
# CDC hash
# --------------------------------------------------------------------------
def row_hash(*columns: str) -> Column:
    """md5 fingerprint of the given columns, always in the same order.
    Each value is trimmed text; NULL becomes '~NULL~' (so NULL and '' stay different);
    values are joined with '||'. Same values -> same hash; any change -> a different hash.
    Example: row_hash("city", "state") for Pune, Maharashtra = md5("Pune||Maharashtra")"""
    parts = []
    for c in columns:
        # value as trimmed text; if it is NULL, use the marker text ~NULL~ instead
        parts.append(F.coalesce(F.trim(F.col(c).cast("string")), F.lit("~NULL~")))
    # join the parts with || and take the md5 (32 hex characters)
    return F.md5(F.concat_ws("||", *parts))


# --------------------------------------------------------------------------
# Checks and the ops tables
# --------------------------------------------------------------------------
def check(layer: str, table: str, name: str, rows_failed: int, severity: str = "BLOCK",
          rows_checked: int = 0, passed: bool = None, detail: str = "") -> dict:
    """One check result. passed defaults to "no failed rows".
    severity BLOCK = stop the pipeline if it fails; WARN = record it and carry on."""
    if passed is None:
        passed = rows_failed == 0
    return {"layer": layer, "table": table, "check": name, "rows_checked": rows_checked,
            "rows_failed": rows_failed, "severity": severity, "passed": passed, "detail": detail}


def failed_blocks(checks: list) -> list:
    """The BLOCK checks that failed."""
    failed = []
    for c in checks:
        if c["severity"] == "BLOCK" and not c["passed"]:
            failed.append(c)
    return failed


def stop_if_blocked(checks: list) -> None:
    """Stop the task (and so the job) if any BLOCK check failed."""
    failed = failed_blocks(checks)
    if failed:
        # one readable message listing every failed check
        names = []
        for c in failed:
            names.append(c["check"] + " on " + c["table"])
        raise BlockingCheckFailed("; ".join(names))


def record_checks(ctx: Ctx, checks: list) -> None:
    """Save check results to ops.dq_results (one row per check)."""
    if not checks:
        return
    now = datetime.utcnow()
    # turn each check dict into one row (a tuple) in a fixed column order
    rows = []
    for c in checks:
        rows.append((ctx.run_id, ctx.ds, c["layer"], c["table"], c["check"], int(c.get("rows_checked") or 0),
                     int(c.get("rows_failed") or 0), c["severity"], bool(c["passed"]), str(c.get("detail", "")), now))
    df = ctx.spark.createDataFrame(rows, "run_id string, ingest_date string, layer string, table_name string, "
                                         "check_name string, rows_checked long, rows_failed long, severity string, "
                                         "passed boolean, detail string, checked_at timestamp")
    append(ctx, df, ctx.t("ops", "dq_results"))


def recon(check_id: str, description: str, expected, actual, tolerance=0) -> dict:
    """One reconciliation: two numbers that must agree (within the tolerance).
    Example: R1 = rows in the manifest (expected) vs rows loaded into bronze (actual)."""
    return {"check_id": check_id, "description": description, "expected": expected,
            "actual": actual, "tolerance": tolerance}


def record_recon(ctx: Ctx, items: list) -> None:
    """Save reconciliations to ops.reconciliation (expected, actual, difference, passed)."""
    if not items:
        return
    now = datetime.utcnow()
    rows = []
    for r in items:
        expected = float(r["expected"])
        actual = float(r["actual"])
        tolerance = float(r.get("tolerance", 0))
        passed = abs(actual - expected) <= tolerance        # equal, or close enough
        rows.append((ctx.run_id, ctx.ds, r["check_id"], r["description"], expected, actual,
                     round(actual - expected, 2), passed, now))
    df = ctx.spark.createDataFrame(rows, "run_id string, ingest_date string, check_id string, description string, "
                                         "expected double, actual double, difference double, passed boolean, "
                                         "checked_at timestamp")
    append(ctx, df, ctx.t("ops", "reconciliation"))


def save_state(ctx: Ctx, key: str, value) -> None:
    """Pass a small fact from one task to a later task of the same run (ops.run_state).
    Tasks run as separate programs, so they cannot share Python variables: they share this table."""
    df = ctx.spark.createDataFrame([(ctx.run_id, ctx.ds, key, json.dumps(value), datetime.utcnow())],
                                   "run_id string, ingest_date string, key string, value string, saved_at timestamp")
    append(ctx, df, ctx.t("ops", "run_state"))


def load_state(ctx: Ctx, key: str):
    """Read back a fact saved earlier in this run (None if there is none)."""
    table = ctx.t("ops", "run_state")
    if not ctx.exists(table):
        return None
    # rows of THIS run with this key; take the newest one
    rows = ctx.spark.table(table).where((F.col("run_id") == ctx.run_id) & (F.col("key") == key))
    latest = rows.orderBy(F.col("saved_at").desc()).first()
    if latest is None:
        return None
    return json.loads(latest["value"])        # JSON text back to a Python value
