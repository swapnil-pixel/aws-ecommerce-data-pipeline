"""
Glue job 1: ecom_raw_to_processed

Reads one day of raw data (JSON orders, CSV customers and products), applies
schema, validation and de-duplication, and writes clean Parquet to the
processed layer, partitioned by ingest_date.

    s3://BUCKET/raw/<entity>/ingest_date=YYYY-MM-DD/        (input)
    s3://BUCKET/processed/<entity>/ingest_date=YYYY-MM-DD/  (output)
    s3://BUCKET/processed/_rejected/orders/ingest_date=.../ (invalid orders + reason)

Job parameters:
    --BUCKET       data lake bucket name
    --INGEST_DATE  the day to process, YYYY-MM-DD

The job is idempotent: re-running a day overwrites only that day's partition.
"""

import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (DecimalType, IntegerType, StringType,
                               StructField, StructType)

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET", "INGEST_DATE"])
BUCKET = args["BUCKET"]
INGEST_DATE = args["INGEST_DATE"]
RAW = f"s3://{BUCKET}/raw"
PROCESSED = f"s3://{BUCKET}/processed"

sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

# Overwrite only the partitions we write, never the whole table
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

VALID_STATUSES = ["PENDING", "SHIPPED", "COMPLETED", "CANCELLED"]

# Schema-on-read: we decide the types, not the file
ORDERS_SCHEMA = StructType([
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("product_id", StringType()),
    StructField("order_timestamp", StringType()),
    StructField("quantity", IntegerType()),
    StructField("unit_price", DecimalType(10, 2)),
    StructField("discount_amount", DecimalType(10, 2)),
    StructField("order_status", StringType()),
    StructField("payment_method", StringType()),
    StructField("updated_at", StringType()),
])


def latest_per_key(df: DataFrame, key: str, order_col: str) -> DataFrame:
    """Keep one row per key: the one with the newest order_col."""
    w = Window.partitionBy(key).orderBy(F.col(order_col).desc())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def write_partition(df: DataFrame, entity: str) -> None:
    (df.withColumn("ingest_date", F.lit(INGEST_DATE))
       .write.mode("overwrite")
       .partitionBy("ingest_date")
       .parquet(f"{PROCESSED}/{entity}"))


# --------------------------------------------------------------------------
# Orders
# --------------------------------------------------------------------------
orders_raw = spark.read.schema(ORDERS_SCHEMA).json(f"{RAW}/orders/ingest_date={INGEST_DATE}/")
raw_count = orders_raw.count()

orders = (orders_raw
          .withColumn("order_id", F.trim("order_id"))
          .withColumn("customer_id", F.trim("customer_id"))
          .withColumn("product_id", F.trim("product_id"))
          .withColumn("order_status", F.upper(F.trim("order_status")))
          .withColumn("payment_method", F.upper(F.trim("payment_method")))
          .withColumn("order_ts", F.to_timestamp("order_timestamp", "yyyy-MM-dd HH:mm:ss"))
          .withColumn("updated_at", F.to_timestamp("updated_at", "yyyy-MM-dd HH:mm:ss"))
          .drop("order_timestamp"))

# Validation rules: each failed rule gives a reason; a row with no reason is valid
reject_reason = (F.when(F.col("order_id").isNull(), "missing order_id")
                  .when(F.col("customer_id").isNull(), "missing customer_id")
                  .when(F.col("product_id").isNull(), "missing product_id")
                  .when(F.col("order_ts").isNull(), "invalid order_timestamp")
                  .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), "quantity must be positive")
                  .when(F.col("unit_price").isNull() | (F.col("unit_price") < 0), "invalid unit_price")
                  .when(~F.col("order_status").isin(VALID_STATUSES), "unknown order_status"))
orders = orders.withColumn("reject_reason", reject_reason)

rejected = orders.where(F.col("reject_reason").isNotNull())
valid = orders.where(F.col("reject_reason").isNull()).drop("reject_reason")

# Exact duplicates and status updates: keep the latest version of each order
valid = latest_per_key(valid, "order_id", "updated_at")

valid = (valid
         .withColumn("discount_amount", F.coalesce("discount_amount", F.lit(0)).cast(DecimalType(10, 2)))
         .withColumn("total_amount",
                     F.round(F.col("quantity") * F.col("unit_price") - F.col("discount_amount"), 2)
                      .cast(DecimalType(12, 2)))
         .withColumn("order_date", F.to_date("order_ts"))
         .withColumn("processed_at", F.current_timestamp())
         .select("order_id", "customer_id", "product_id", "order_ts", "order_date",
                 "quantity", "unit_price", "discount_amount", "total_amount",
                 "order_status", "payment_method", "updated_at", "processed_at"))

write_partition(valid, "orders")
write_partition(rejected.withColumn("rejected_at", F.current_timestamp()), "_rejected/orders")

# --------------------------------------------------------------------------
# Customers (daily full snapshot)
# --------------------------------------------------------------------------
customers_raw = spark.read.option("header", "true").csv(f"{RAW}/customers/ingest_date={INGEST_DATE}/")
customers = (customers_raw
             .select([F.trim(F.col(c)).alias(c) for c in customers_raw.columns])
             .withColumn("email", F.lower("email"))
             .withColumn("signup_date", F.to_date("signup_date"))
             .withColumn("updated_at", F.to_timestamp("updated_at", "yyyy-MM-dd HH:mm:ss"))
             .where(F.col("customer_id").isNotNull()))
customers = latest_per_key(customers, "customer_id", "updated_at")
customers = customers.select("customer_id", "first_name", "last_name", "email", "phone",
                             "city", "state", "country", "signup_date", "updated_at")
write_partition(customers, "customers")

# --------------------------------------------------------------------------
# Products (daily full snapshot)
# --------------------------------------------------------------------------
products_raw = spark.read.option("header", "true").csv(f"{RAW}/products/ingest_date={INGEST_DATE}/")
products = (products_raw
            .select([F.trim(F.col(c)).alias(c) for c in products_raw.columns])
            .withColumn("unit_price", F.col("unit_price").cast(DecimalType(10, 2)))
            .withColumn("is_active", F.lower("is_active") == "true")
            .withColumn("updated_at", F.to_timestamp("updated_at", "yyyy-MM-dd HH:mm:ss"))
            .where(F.col("product_id").isNotNull()))
products = latest_per_key(products, "product_id", "updated_at")
products = products.select("product_id", "product_name", "category", "brand",
                           "unit_price", "is_active", "updated_at")
write_partition(products, "products")

# --------------------------------------------------------------------------
# Run summary (visible in CloudWatch logs)
# --------------------------------------------------------------------------
print(f"[summary] ingest_date={INGEST_DATE} raw_orders={raw_count} "
      f"valid_orders={valid.count()} rejected_orders={rejected.count()} "
      f"customers={customers.count()} products={products.count()}")

job.commit()
