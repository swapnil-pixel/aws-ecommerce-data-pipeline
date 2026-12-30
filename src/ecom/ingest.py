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
    # _metadata.file_path is a hidden column Spark gives every row: the file it came from
    path = F.col("_metadata.file_path")
    df = df.withColumn("_source_file", path)
    # take the date out of the folder name .../ingest_date=2026-12-10/part-0000.json.gz
    df = df.withColumn("_ingest_date", F.to_date(F.regexp_extract(path, r"ingest_date=(\d{4}-\d{2}-\d{2})", 1)))
    df = df.withColumn("_loaded_at", F.current_timestamp())
    return df


def as_text(df: DataFrame) -> DataFrame:
    """Every top-level column as text; nested columns (like items[]) as their JSON text.
    This is what Auto Loader does on Databricks, so local runs match."""
    columns = []
    # look at every column and decide how to turn it into text
    for field in df.schema.fields:
        kind = field.dataType.typeName()
        # nested column (e.g. items[]) -> its JSON text
        if kind in ("struct", "array", "map"):
            columns.append(F.to_json(F.col(field.name)).alias(field.name))
        # already text -> keep as it is
        elif isinstance(field.dataType, StringType):
            columns.append(F.col(field.name))
        else:
            # number, boolean, ... -> cast to text
            columns.append(F.col(field.name).cast("string").alias(field.name))
    return df.select(*columns)


def load_with_auto_loader(ctx: Ctx, dataset: str) -> None:
    """Databricks: load every new file of the dataset (all days) into bronze, once."""
    if dataset in JSON_DATASETS:
        # orders, payments, returns, clickstream are JSON files; the rest are CSV
        file_format = "json"
    else:
        file_format = "csv"
    # Auto Loader = a stream reader with format "cloudFiles"
    reader = ctx.spark.readStream.format("cloudFiles")
    reader = reader.option("cloudFiles.format", file_format)
    reader = reader.option("cloudFiles.schemaLocation", ctx.checkpoint(f"schema_{dataset}"))   # remembered columns
    # a new field in the files becomes a new column in the table
    reader = reader.option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    reader = reader.option("cloudFiles.inferColumnTypes", "false")       # bronze keeps text
    # values that do not fit the known columns are kept here, not lost
    reader = reader.option("rescuedDataColumn", "_rescued_data")
    # CSV: the first line is the header; keep spaces exactly as delivered
    if file_format == "csv":
        reader = reader.option("header", "true")
        reader = reader.option("ignoreLeadingWhiteSpace", "false").option("ignoreTrailingWhiteSpace", "false")
    # read the dataset's whole folder (all days); the checkpoint skips files already loaded
    stream = add_audit_columns(reader.load(ctx.landing_path(dataset)))

    # When a new field appears (e.g. gift_wrap), addNewColumns stops the stream ONCE after saving
    # the new schema. Running it a second time continues with the new column.
    try:
        write_stream(ctx, stream, dataset)
    except Exception as error:   # noqa: BLE001
        # any other error is a real problem: stop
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
    # today's folder only, e.g. landing/orders/ingest_date=2026-12-10
    path = ctx.day_path(dataset)
    if dataset in JSON_DATASETS:
        # JSON files: Spark reads the column names from the data
        df = ctx.spark.read.json(path)
    else:
        df = (ctx.spark.read.option("header", "true")
              .option("ignoreLeadingWhiteSpace", "false").option("ignoreTrailingWhiteSpace", "false")
              .csv(path))
    # same shape as on Databricks: all text + audit columns + an empty _rescued_data
    df = add_audit_columns(as_text(df))
    df = df.withColumn("_rescued_data", F.lit(None).cast("string"))
    # replace today's rows (a re-run does not add them twice)
    replace_where(ctx, df, ctx.t("bronze", f"{dataset}_raw"), f"_ingest_date = DATE'{ctx.ds}'")


def drop_replaced_files(ctx: Ctx, dataset: str) -> None:
    """If a day was generated again, its old files are gone from S3 but their rows are
    still in bronze: delete the rows whose file is no longer in the day's folder."""
    # the files that are in today's folder right now
    current_files = list_files(ctx, ctx.day_path(dataset))
    if not current_files:
        return
    # build the SQL list 'part-0000.json.gz', 'part-0001.json.gz', ...
    names = []
    for path in current_files:
        file_name = path.rstrip("/").split("/")[-1].replace("'", "")
        names.append("'" + file_name + "'")
    # delete today's bronze rows whose file name is not in that list
    ctx.sql(f"DELETE FROM {ctx.t('bronze', dataset + '_raw')} "
            f"WHERE _ingest_date = DATE'{ctx.ds}' "
            f"AND element_at(split(_source_file, '/'), -1) NOT IN ({', '.join(names)})")


def order_amounts_by_currency(ctx: Ctx) -> dict:
    """Sum of quantity x unit_price - discount over all order lines of the day, per currency."""
    orders = read_day(ctx, "bronze", "orders_raw", "_ingest_date")
    # JSON text -> array of lines -> one row per line (explode)
    lines = orders.select("currency", F.explode(F.from_json("items", ITEMS_SCHEMA)).alias("i"))
    # money of one line, in the order's own currency
    amount = F.col("i.quantity") * F.col("i.unit_price") - F.col("i.discount")
    sums = {}
    # total per currency; NULL currency is stored under the key "NULL"
    for row in lines.groupBy("currency").agg(F.round(F.sum(amount), 2).alias("s")).collect():
        sums[row["currency"] or "NULL"] = float(row["s"] or 0)
    return sums


def run(ctx: Ctx) -> None:
    """Task 1: manifest check -> load 10 datasets into bronze -> R1 and R2 -> save results."""
    start(ctx)
    checks = []
    recons = []

    # 1. the manifest says the delivery is complete, and what it contains
    try:
        manifest = read_manifest(ctx)
    except Exception as error:   # noqa: BLE001
        record_checks(ctx, [check("landing", "manifest", "manifest present", 0, passed=False, detail=str(error)[:300])])
        raise BlockingCheckFailed(f"No manifest for {ctx.ds}: the delivery is not complete") from error
    # dataset name -> its manifest entry (rows, files, money totals)
    listed = {}
    for entry in manifest["datasets"]:
        listed[entry["dataset"]] = entry
    # datasets we expect but the manifest does not list
    missing = sorted(set(DATASETS) - set(listed))
    checks.append(check("landing", "manifest", "manifest lists all 10 datasets", len(missing),
                        rows_checked=len(listed), passed=set(listed) == set(DATASETS), detail=",".join(missing)))

    # 2. load the files into bronze
    for dataset in DATASETS:
        if ON_DATABRICKS:
            # Databricks: Auto Loader, then clean up rows of re-generated files
            load_with_auto_loader(ctx, dataset)
            drop_replaced_files(ctx, dataset)
        else:
            # laptop: plain batch read of today's folder
            load_batch(ctx, dataset)
        print(f"bronze {dataset}: loaded")

    # 3. R1: bronze has exactly the rows the manifest lists
    for dataset in DATASETS:
        n = read_day(ctx, "bronze", f"{dataset}_raw", "_ingest_date").count()
        # -1 if the manifest does not list it, so the check fails
        expected = listed.get(dataset, {}).get("rows", -1)
        recons.append(recon("R1", f"{dataset}: bronze rows = manifest rows", expected, n))
        checks.append(check("bronze", f"{dataset}_raw", "R1 rows match manifest", abs(n - expected),
                            rows_checked=n, passed=n == expected))

    # 4. R2: the money in the order lines matches the manifest's control totals
    sums = order_amounts_by_currency(ctx)
    for currency, expected in listed["orders"].get("line_amount_by_currency", {}).items():
        actual = sums.get(currency, 0.0)
        # allow 5 paise of rounding difference
        ok = abs(actual - expected) <= 0.05
        recons.append(recon("R2", f"orders {currency}: line amounts = manifest control total", expected, actual, 0.05))
        checks.append(check("bronze", "orders_raw", f"R2 control total {currency}", 0 if ok else 1, rows_checked=1))

    # 5. fields Auto Loader could not place (a warning, not a stop)
    orders = read_day(ctx, "bronze", "orders_raw", "_ingest_date")
    rescued = orders.where(F.col("_rescued_data").isNotNull()).count()
    checks.append(check("bronze", "orders_raw", "unexpected fields rescued", rescued, "WARN"))

    # save everything to the ops tables, then stop if a BLOCK check failed
    record_recon(ctx, recons)
    record_checks(ctx, checks)
    stop_if_blocked(checks)
    print(f"ingest_bronze {ctx.ds}: OK")


if __name__ == "__main__":
    run(ctx_from_args())
