"""
Task 1: ingest_bronze. Load the delivered files into the 10 bronze tables.

On Databricks: Auto Loader (cloudFiles) reads only files it has not loaded before,
remembers them in a checkpoint, and adds new fields to the table (schema evolution).
Locally: a plain batch read of the day's folder (Auto Loader exists only on Databricks).

Bronze keeps every top-level field as text exactly as delivered, plus:
    _ingest_date   the delivery day (from the folder name)
    _source_file   the file the row came from
    _loaded_at     when it was loaded
    _rescued_data  fields that did not match the schema (Auto Loader)

Then the checks that guard everything after it:
    manifest exists and lists all 10 datasets          BLOCK
    R1  rows in bronze for the day = rows in manifest   BLOCK
    R2  order line amounts per currency = manifest      BLOCK
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructType

from common import (DATASETS, JSON_DATASETS, ON_DATABRICKS, BlockingCheckFailed, Ctx, failed_blocks,
                    list_files, read_manifest, record_checks, record_recon, replace_where, start)

ITEMS_SCHEMA = "array<struct<line_no:int,product_id:string,quantity:int,unit_price:double,discount:double>>"


def add_audit_columns(df: DataFrame, path_col) -> DataFrame:
    return (df.withColumn("_source_file", path_col)
              .withColumn("_ingest_date", F.to_date(F.regexp_extract(path_col, r"ingest_date=(\d{4}-\d{2}-\d{2})", 1)))
              .withColumn("_loaded_at", F.current_timestamp()))


def as_text(df: DataFrame) -> DataFrame:
    """Every top-level field as text; nested fields as their JSON text (what Auto Loader does)."""
    cols = []
    for f in df.schema.fields:
        if f.dataType.typeName() in ("struct", "array", "map"):
            cols.append(F.to_json(F.col(f.name)).alias(f.name))
        elif isinstance(f.dataType, StringType):
            cols.append(F.col(f.name))
        else:
            cols.append(F.col(f.name).cast("string").alias(f.name))
    return df.select(*cols)


def load_with_auto_loader(ctx: Ctx, dataset: str) -> None:
    fmt = "json" if dataset in JSON_DATASETS else "csv"
    reader = (ctx.spark.readStream.format("cloudFiles")
              .option("cloudFiles.format", fmt)
              .option("cloudFiles.schemaLocation", ctx.checkpoint(f"schema_{dataset}"))
              .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
              .option("cloudFiles.inferColumnTypes", "false")        # bronze keeps text
              .option("rescuedDataColumn", "_rescued_data"))
    if fmt == "csv":
        reader = reader.option("header", "true").option("ignoreLeadingWhiteSpace", "false") \
                       .option("ignoreTrailingWhiteSpace", "false")
    stream = add_audit_columns(reader.load(ctx.landing_path(dataset)), F.col("_metadata.file_path"))
    # addNewColumns stops the stream once when a new field appears (e.g. gift_wrap); the retry continues
    for attempt in (1, 2):
        try:
            (stream.writeStream.option("checkpointLocation", ctx.checkpoint(f"bronze_{dataset}"))
                   .option("mergeSchema", "true").trigger(availableNow=True)
                   .toTable(ctx.t("bronze", f"{dataset}_raw")).awaitTermination())
            return
        except Exception as e:   # noqa: BLE001
            if attempt == 2 or "UNKNOWN_FIELD" not in str(e).upper().replace(" ", "_"):
                raise
            print(f"{dataset}: new field found, schema updated, retrying once")


def load_batch(ctx: Ctx, dataset: str) -> None:
    path = ctx.day_path(dataset)
    if dataset in JSON_DATASETS:
        df = ctx.spark.read.json(path)
    else:
        df = (ctx.spark.read.option("header", "true").option("ignoreLeadingWhiteSpace", "false")
              .option("ignoreTrailingWhiteSpace", "false").csv(path))
    df = add_audit_columns(as_text(df), F.col("_metadata.file_path")).withColumn("_rescued_data", F.lit(None).cast("string"))
    replace_where(ctx, df, ctx.t("bronze", f"{dataset}_raw"), f"_ingest_date = DATE'{ctx.ds}'")


def drop_replaced_files(ctx: Ctx, dataset: str) -> None:
    """If the day was re-generated, its old files are gone: remove their rows from bronze."""
    current = list_files(ctx, ctx.day_path(dataset))
    if not current:
        return
    table = ctx.t("bronze", f"{dataset}_raw")
    names = ", ".join("'" + p.rstrip("/").split("/")[-1].replace("'", "") + "'" for p in current)
    ctx.sql(f"DELETE FROM {table} WHERE _ingest_date = DATE'{ctx.ds}' "
            f"AND element_at(split(_source_file, '/'), -1) NOT IN ({names})")


def run(ctx: Ctx) -> None:
    start(ctx)
    checks = []
    try:
        manifest = read_manifest(ctx)
        listed = {m["dataset"]: m for m in manifest["datasets"]}
        ok = set(listed) == set(DATASETS)
        checks.append({"layer": "landing", "table": "manifest", "check": "manifest lists all 10 datasets",
                       "rows_checked": len(listed), "rows_failed": 0 if ok else 1, "severity": "BLOCK",
                       "passed": ok, "detail": ",".join(sorted(set(DATASETS) - set(listed)))})
    except Exception as e:   # noqa: BLE001
        record_checks(ctx, [{"layer": "landing", "table": "manifest", "check": "manifest present",
                             "severity": "BLOCK", "passed": False, "detail": str(e)[:300]}])
        raise BlockingCheckFailed(f"No manifest for {ctx.ds}: the delivery is not complete") from e

    for dataset in DATASETS:
        if ON_DATABRICKS:
            load_with_auto_loader(ctx, dataset)
            drop_replaced_files(ctx, dataset)
        else:
            load_batch(ctx, dataset)
        print(f"bronze {dataset}: loaded")

    recon = []
    for dataset in DATASETS:
        n = ctx.spark.table(ctx.t("bronze", f"{dataset}_raw")).where(F.col("_ingest_date") == F.lit(ctx.ds).cast("date")).count()
        expected = listed.get(dataset, {}).get("rows", -1)
        recon.append({"check_id": "R1", "description": f"{dataset}: bronze rows = manifest rows",
                      "expected": expected, "actual": n, "tolerance": 0})
        checks.append({"layer": "bronze", "table": f"{dataset}_raw", "check": "R1 rows match manifest",
                       "rows_checked": n, "rows_failed": abs(n - expected), "severity": "BLOCK", "passed": n == expected})

    # R2: money control totals for orders
    orders = (ctx.spark.table(ctx.t("bronze", "orders_raw")).where(F.col("_ingest_date") == F.lit(ctx.ds).cast("date"))
              .select("currency", F.explode(F.from_json("items", ITEMS_SCHEMA)).alias("i")))
    sums = {r["currency"] or "NULL": float(r["s"] or 0) for r in
            orders.groupBy("currency").agg(F.round(F.sum(F.col("i.quantity") * F.col("i.unit_price") - F.col("i.discount")), 2).alias("s")).collect()}
    for cur, expected in listed["orders"].get("line_amount_by_currency", {}).items():
        actual = sums.get(cur, 0.0)
        recon.append({"check_id": "R2", "description": f"orders {cur}: line amounts = manifest control total",
                      "expected": expected, "actual": actual, "tolerance": 0.05})
        checks.append({"layer": "bronze", "table": "orders_raw", "check": f"R2 control total {cur}",
                       "rows_checked": 1, "rows_failed": 0 if abs(actual - expected) <= 0.05 else 1,
                       "severity": "BLOCK", "passed": abs(actual - expected) <= 0.05})

    rescued = (ctx.spark.table(ctx.t("bronze", "orders_raw")).where(F.col("_ingest_date") == F.lit(ctx.ds).cast("date"))
               .where(F.col("_rescued_data").isNotNull()).count())
    checks.append({"layer": "bronze", "table": "orders_raw", "check": "unexpected fields rescued",
                   "rows_checked": 0, "rows_failed": rescued, "severity": "WARN", "passed": rescued == 0})

    record_recon(ctx, recon)
    record_checks(ctx, checks)
    blocks = failed_blocks(checks)
    if blocks:
        raise BlockingCheckFailed("; ".join(b["check"] + " on " + b["table"] for b in blocks))
    print(f"ingest_bronze {ctx.ds}: OK")


if __name__ == "__main__":
    run(Ctx.from_args())
