"""
Task 1: ingest_bronze. Load the delivered files into the 10 bronze tables (bronze.<dataset>_raw).

On Databricks: Auto Loader (format "cloudFiles") reads only the files it has not loaded
before. It remembers them in a checkpoint folder, and adds new fields to the table
(schema evolution). Locally: a plain read of the day's folder (Auto Loader is Databricks-only).

Bronze keeps every top-level field as TEXT, exactly as delivered, plus 4 audit columns:
    _ingest_date   the delivery day (taken from the folder name ingest_date=...)
    _source_file   the file the row came from
    _loaded_at     when it was loaded
    _rescued_data  fields that did not fit the schema (Auto Loader puts them here)

Then the checks that protect everything after it:
    manifest exists and lists all 10 datasets           BLOCK
    R1  rows in bronze for the day = rows in manifest    BLOCK
    R2  order line money per currency = manifest total   BLOCK
    unexpected fields were rescued                      WARN
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from common import (DATASETS, JSON_DATASETS, ON_DATABRICKS, BlockingCheckFailed, Ctx, check, ctx_from_args,
                    list_files, read_day, read_manifest, recon, record_checks, record_recon, replace_where,
                    start, stop_if_blocked)

# the shape of one order line inside the orders' items[] array
ITEMS_SCHEMA = "array<struct<line_no:int,product_id:string,quantity:int,unit_price:double,discount:double>>"


def add_audit_columns(df: DataFrame) -> DataFrame:
    """Add _source_file, _ingest_date (from the folder name) and _loaded_at."""
    path = F.col("_metadata.file_path")
    df = df.withColumn("_source_file", path)
    df = df.withColumn("_ingest_date", F.to_date(F.regexp_extract(path, r"ingest_date=(\d{4}-\d{2}-\d{2})", 1)))
    df = df.withColumn("_loaded_at", F.current_timestamp())
    return df


def as_text(df: DataFrame) -> DataFrame:
    """Every top-level column as text; nested columns (like items[]) as their JSON text.
    This is what Auto Loader does on Databricks, so local runs match."""
    columns = []
    for field in df.schema.fields:
        kind = field.dataType.typeName()
        if kind in ("struct", "array", "map"):
            columns.append(F.to_json(F.col(field.name)).alias(field.name))
        elif isinstance(field.dataType, StringType):
            columns.append(F.col(field.name))
        else:
            columns.append(F.col(field.name).cast("string").alias(field.name))
    return df.select(*columns)


def load_with_auto_loader(ctx: Ctx, dataset: str) -> None:
    """Databricks: load every new file of the dataset (all days) into bronze, once."""
    if dataset in JSON_DATASETS:
        file_format = "json"
    else:
        file_format = "csv"
    reader = ctx.spark.readStream.format("cloudFiles")
    reader = reader.option("cloudFiles.format", file_format)
    reader = reader.option("cloudFiles.schemaLocation", ctx.checkpoint(f"schema_{dataset}"))   # remembered columns
    reader = reader.option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    reader = reader.option("cloudFiles.inferColumnTypes", "false")       # bronze keeps text
    reader = reader.option("rescuedDataColumn", "_rescued_data")
    if file_format == "csv":
        reader = reader.option("header", "true")
        reader = reader.option("ignoreLeadingWhiteSpace", "false").option("ignoreTrailingWhiteSpace", "false")
    stream = add_audit_columns(reader.load(ctx.landing_path(dataset)))

    # When a new field appears (e.g. gift_wrap), addNewColumns stops the stream ONCE after saving
    # the new schema. Running it a second time continues with the new column.
    try:
        write_stream(ctx, stream, dataset)
    except Exception as error:   # noqa: BLE001
        if "UNKNOWN_FIELD" not in str(error).upper().replace(" ", "_"):
            raise
        print(f"{dataset}: new field found, schema updated, running once more")
        write_stream(ctx, stream, dataset)


def write_stream(ctx: Ctx, stream: DataFrame, dataset: str) -> None:
    """Append the new files' rows to bronze, then stop (availableNow = what is there now)."""
    (stream.writeStream
           .option("checkpointLocation", ctx.checkpoint(f"bronze_{dataset}"))   # remembered files
           .option("mergeSchema", "true")
           .trigger(availableNow=True)
           .toTable(ctx.t("bronze", f"{dataset}_raw"))
           .awaitTermination())


def load_batch(ctx: Ctx, dataset: str) -> None:
    """Local runs: read today's folder and replace today's rows in bronze."""
    path = ctx.day_path(dataset)
    if dataset in JSON_DATASETS:
        df = ctx.spark.read.json(path)
    else:
        df = (ctx.spark.read.option("header", "true")
              .option("ignoreLeadingWhiteSpace", "false").option("ignoreTrailingWhiteSpace", "false")
              .csv(path))
    df = add_audit_columns(as_text(df))
    df = df.withColumn("_rescued_data", F.lit(None).cast("string"))
    replace_where(ctx, df, ctx.t("bronze", f"{dataset}_raw"), f"_ingest_date = DATE'{ctx.ds}'")


def drop_replaced_files(ctx: Ctx, dataset: str) -> None:
    """If a day was generated again, its old files are gone from S3 but their rows are
    still in bronze: delete the rows whose file is no longer in the day's folder."""
    current_files = list_files(ctx, ctx.day_path(dataset))
    if not current_files:
        return
    names = []
    for path in current_files:
        file_name = path.rstrip("/").split("/")[-1].replace("'", "")
        names.append("'" + file_name + "'")
    ctx.sql(f"DELETE FROM {ctx.t('bronze', dataset + '_raw')} "
            f"WHERE _ingest_date = DATE'{ctx.ds}' "
            f"AND element_at(split(_source_file, '/'), -1) NOT IN ({', '.join(names)})")


def order_amounts_by_currency(ctx: Ctx) -> dict:
    """Sum of quantity x unit_price - discount over all order lines of the day, per currency."""
    orders = read_day(ctx, "bronze", "orders_raw", "_ingest_date")
    lines = orders.select("currency", F.explode(F.from_json("items", ITEMS_SCHEMA)).alias("i"))
    amount = F.col("i.quantity") * F.col("i.unit_price") - F.col("i.discount")
    sums = {}
    for row in lines.groupBy("currency").agg(F.round(F.sum(amount), 2).alias("s")).collect():
        sums[row["currency"] or "NULL"] = float(row["s"] or 0)
    return sums


def run(ctx: Ctx) -> None:
    start(ctx)
    checks = []
    recons = []

    # 1. the manifest says the delivery is complete, and what it contains
    try:
        manifest = read_manifest(ctx)
    except Exception as error:   # noqa: BLE001
        record_checks(ctx, [check("landing", "manifest", "manifest present", 0, passed=False, detail=str(error)[:300])])
        raise BlockingCheckFailed(f"No manifest for {ctx.ds}: the delivery is not complete") from error
    listed = {}
    for entry in manifest["datasets"]:
        listed[entry["dataset"]] = entry
    missing = sorted(set(DATASETS) - set(listed))
    checks.append(check("landing", "manifest", "manifest lists all 10 datasets", len(missing),
                        rows_checked=len(listed), passed=set(listed) == set(DATASETS), detail=",".join(missing)))

    # 2. load the files into bronze
    for dataset in DATASETS:
        if ON_DATABRICKS:
            load_with_auto_loader(ctx, dataset)
            drop_replaced_files(ctx, dataset)
        else:
            load_batch(ctx, dataset)
        print(f"bronze {dataset}: loaded")

    # 3. R1: bronze has exactly the rows the manifest lists
    for dataset in DATASETS:
        n = read_day(ctx, "bronze", f"{dataset}_raw", "_ingest_date").count()
        expected = listed.get(dataset, {}).get("rows", -1)
        recons.append(recon("R1", f"{dataset}: bronze rows = manifest rows", expected, n))
        checks.append(check("bronze", f"{dataset}_raw", "R1 rows match manifest", abs(n - expected),
                            rows_checked=n, passed=n == expected))

    # 4. R2: the money in the order lines matches the manifest's control totals
    sums = order_amounts_by_currency(ctx)
    for currency, expected in listed["orders"].get("line_amount_by_currency", {}).items():
        actual = sums.get(currency, 0.0)
        ok = abs(actual - expected) <= 0.05
        recons.append(recon("R2", f"orders {currency}: line amounts = manifest control total", expected, actual, 0.05))
        checks.append(check("bronze", "orders_raw", f"R2 control total {currency}", 0 if ok else 1, rows_checked=1))

    # 5. fields Auto Loader could not place (a warning, not a stop)
    orders = read_day(ctx, "bronze", "orders_raw", "_ingest_date")
    rescued = orders.where(F.col("_rescued_data").isNotNull()).count()
    checks.append(check("bronze", "orders_raw", "unexpected fields rescued", rescued, "WARN"))

    record_recon(ctx, recons)
    record_checks(ctx, checks)
    stop_if_blocked(checks)
    print(f"ingest_bronze {ctx.ds}: OK")


if __name__ == "__main__":
    run(ctx_from_args())
