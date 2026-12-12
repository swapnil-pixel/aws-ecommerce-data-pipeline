"""
Glue job 2: ecom_processed_to_curated

Loads one day of processed data into the curated Iceberg tables:

    dim_products     SCD Type 1  (MERGE: update changed rows, insert new ones)
    dim_customers    SCD Type 2  (MERGE: close the old row, insert a new current row)
    fact_orders      upsert      (MERGE on order_id, newest updated_at wins)
    agg_daily_sales  rebuilt for every order_date touched by this batch

Job parameters:
    --BUCKET              data lake bucket name
    --INGEST_DATE         the day to load, YYYY-MM-DD
    --datalake-formats    iceberg   (required: loads the Iceberg libraries)

The Iceberg tables must already exist (sql/03_curated_iceberg_tables.sql).
The job is idempotent: re-running a day changes nothing the second time.
"""

import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.conf import SparkConf
from pyspark.context import SparkContext
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET", "INGEST_DATE"])
BUCKET = args["BUCKET"]
INGEST_DATE = args["INGEST_DATE"]
PROCESSED = f"s3://{BUCKET}/processed"

CATALOG = "glue_catalog"
DB = f"{CATALOG}.ecom_curated"
FACT_ORDERS = f"{DB}.fact_orders"
DIM_CUSTOMERS = f"{DB}.dim_customers"
DIM_PRODUCTS = f"{DB}.dim_products"
AGG_DAILY_SALES = f"{DB}.agg_daily_sales"

# Iceberg + Glue Data Catalog configuration
conf = SparkConf()
conf.set("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
conf.set(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
conf.set(f"spark.sql.catalog.{CATALOG}.warehouse", f"s3://{BUCKET}/curated/")
conf.set(f"spark.sql.catalog.{CATALOG}.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
conf.set(f"spark.sql.catalog.{CATALOG}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")

sc = SparkContext(conf=conf)
glue_context = GlueContext(sc)
spark = glue_context.spark_session
spark.conf.set("spark.sql.session.timeZone", "UTC")
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

BATCH_TS = F.to_timestamp(F.lit(f"{INGEST_DATE} 00:00:00"))  # SCD2 effective date
END_OF_TIME = F.to_timestamp(F.lit("9999-12-31 00:00:00"))
BEGINNING_OF_TIME = F.to_timestamp(F.lit("1900-01-01 00:00:00"))


def read_processed(entity: str) -> DataFrame:
    base = f"{PROCESSED}/{entity}"
    return (spark.read.option("basePath", base)
            .parquet(f"{base}/ingest_date={INGEST_DATE}")
            .withColumn("ingest_date", F.to_date(F.lit(INGEST_DATE))))


def align_to_table(df: DataFrame, table: str, keep=()) -> DataFrame:
    """Select the target table's columns, cast to the target's exact types.

    This avoids type mismatches in MERGE (e.g. decimal precision, or Spark
    timestamps vs Iceberg 'timestamp without time zone' created by Athena).
    Extra helper columns listed in `keep` are carried through unchanged.
    """
    target = spark.table(table).schema
    cols = [F.col(f.name).cast(f.dataType).alias(f.name) for f in target]
    return df.select(*cols, *[F.col(c) for c in keep])


def row_hash(*cols: str):
    return F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in cols]), 256)


# --------------------------------------------------------------------------
# 1. dim_products - SCD Type 1
# --------------------------------------------------------------------------
products = (read_processed("products")
            .withColumn("record_hash", row_hash("product_name", "category", "brand", "unit_price", "is_active"))
            .withColumn("last_loaded_at", F.current_timestamp()))
align_to_table(products, DIM_PRODUCTS).createOrReplaceTempView("src_products")

spark.sql(f"""
    MERGE INTO {DIM_PRODUCTS} t
    USING src_products s
    ON t.product_id = s.product_id
    WHEN MATCHED AND t.record_hash <> s.record_hash THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

# --------------------------------------------------------------------------
# 2. dim_customers - SCD Type 2
# --------------------------------------------------------------------------
SCD2_COLS = ["first_name", "last_name", "email", "phone", "city", "state", "country"]

incoming = read_processed("customers").withColumn("record_hash", row_hash(*SCD2_COLS))
current = (spark.table(DIM_CUSTOMERS).where("is_current = true")
           .select("customer_id", F.col("record_hash").alias("current_hash")))

compared = incoming.join(current, "customer_id", "left")
new_or_changed = compared.where(F.col("current_hash").isNull() |
                                (F.col("current_hash") != F.col("record_hash")))
changed = new_or_changed.where(F.col("current_hash").isNotNull())
# count BEFORE the MERGE (afterwards the comparison would find nothing new)
n_new_or_changed, n_changed = new_or_changed.count(), changed.count()

versioned = (new_or_changed
             # a brand-new customer's first version is valid "since forever";
             # a changed customer's new version is valid from this batch date
             .withColumn("effective_from", F.when(F.col("current_hash").isNull(), BEGINNING_OF_TIME)
                                            .otherwise(BATCH_TS))
             .withColumn("effective_to", END_OF_TIME)
             .withColumn("is_current", F.lit(True))
             .withColumn("last_loaded_at", F.current_timestamp()))

# Rows with merge_key = customer_id close the old version;
# rows with merge_key = NULL never match, so they insert the new version.
to_close = align_to_table(versioned.where(F.col("current_hash").isNotNull()), DIM_CUSTOMERS) \
    .withColumn("merge_key", F.col("customer_id"))
to_insert = align_to_table(versioned, DIM_CUSTOMERS).withColumn("merge_key", F.lit(None).cast("string"))
to_close.unionByName(to_insert).createOrReplaceTempView("src_customers")

spark.sql(f"""
    MERGE INTO {DIM_CUSTOMERS} t
    USING src_customers s
    ON t.customer_id = s.merge_key AND t.is_current = true
    WHEN MATCHED THEN UPDATE SET
        t.is_current = false,
        t.effective_to = s.effective_from,
        t.last_loaded_at = s.last_loaded_at
    WHEN NOT MATCHED AND s.merge_key IS NULL THEN INSERT
        (customer_id, first_name, last_name, email, phone, city, state, country,
         signup_date, effective_from, effective_to, is_current, record_hash, last_loaded_at)
    VALUES
        (s.customer_id, s.first_name, s.last_name, s.email, s.phone, s.city, s.state, s.country,
         s.signup_date, s.effective_from, s.effective_to, s.is_current, s.record_hash, s.last_loaded_at)
""")

# --------------------------------------------------------------------------
# 3. fact_orders - upsert on order_id
# --------------------------------------------------------------------------
orders = read_processed("orders").withColumn("loaded_at", F.current_timestamp())
align_to_table(orders, FACT_ORDERS).createOrReplaceTempView("src_orders")

spark.sql(f"""
    MERGE INTO {FACT_ORDERS} t
    USING src_orders s
    ON t.order_id = s.order_id
    WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

# --------------------------------------------------------------------------
# 4. agg_daily_sales - rebuild every order_date this batch touched
# --------------------------------------------------------------------------
touched_dates = [r.order_date for r in orders.select("order_date").distinct().collect()]

daily = (spark.table(FACT_ORDERS).alias("f")
         .where(F.col("f.order_date").isin(touched_dates))
         .where(F.col("f.order_status") != "CANCELLED")
         .join(spark.table(DIM_PRODUCTS).alias("p"), F.col("f.product_id") == F.col("p.product_id"), "left")
         .groupBy(F.col("f.order_date").alias("order_date"),
                  F.coalesce(F.col("p.category"), F.lit("Unknown")).alias("category"))
         .agg(F.countDistinct("f.order_id").alias("total_orders"),
              F.sum("f.quantity").alias("total_units"),
              F.sum("f.total_amount").alias("gross_revenue"),
              F.countDistinct("f.customer_id").alias("unique_customers"))
         .withColumn("last_loaded_at", F.current_timestamp()))

align_to_table(daily, AGG_DAILY_SALES).writeTo(AGG_DAILY_SALES).overwritePartitions()

# --------------------------------------------------------------------------
# Run summary (visible in CloudWatch logs)
# --------------------------------------------------------------------------
print(f"[summary] ingest_date={INGEST_DATE} products={products.count()} "
      f"customers_new_or_changed={n_new_or_changed} customers_changed={n_changed} "
      f"orders_in_batch={orders.count()} order_dates_rebuilt={sorted(str(d) for d in touched_dates)}")

job.commit()
