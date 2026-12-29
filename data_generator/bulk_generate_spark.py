"""
Bulk source-data generator in PySpark: millions of rows per day ("big data" mode).

Same idea and same file layout as generate_data.py (the Lambda), so the
pipeline (S3 sensor, Glue jobs, DAG) works unchanged:

    raw/orders/ingest_date=YYYY-MM-DD/part-*.json.gz       (JSON lines, gzip)
    raw/customers/ingest_date=YYYY-MM-DD/part-*.csv.gz     (full snapshot, with header)
    raw/products/ingest_date=YYYY-MM-DD/part-*.csv.gz      (full snapshot, with header)
    control/manifests/ingest_date=YYYY-MM-DD/manifest.json (written last)

The data keeps the same deliberate problems: late orders, status updates of
yesterday's orders, exact duplicates (~2%), invalid rows (~0.16%), messy
emails, customers who move city (SCD2) and products whose price changes (SCD1).

Why Spark: the Lambda builds rows one by one in Python, which is fine for
thousands of rows a day but far too slow for millions. Here every column is a
Spark expression, so the work is spread over all cores (or Glue workers).

Deterministic: every "random" choice is a hash of (date, row id, field name),
not a random-number generator, so the same date and the same volume always
give the same data, however Spark splits the work.

Do NOT mix with the Lambda's data in the same tables: ids and customers differ
(customer ids here have 7 digits). Use one generator per environment.

Run on AWS Glue (Glue 5.0, job parameters):
    --BUCKET          data lake bucket
    --START_DATE      first ingest date, YYYY-MM-DD
    --END_DATE        last ingest date (optional, defaults to START_DATE)
    --ORDERS_PER_DAY  e.g. 1000000 (optional, default 1000000)
    --CUSTOMERS       customers on opening day (optional, default ORDERS_PER_DAY / 10)

Run locally (needs Java 17 and pyspark 3.5):
    python3 bulk_generate_spark.py --start-date 2026-12-10 --orders-per-day 1000000 --output-dir ./big_data
"""

import json
import math
import random
import sys
from datetime import date, datetime, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# --------------------------------------------------------------------------
# Reference data (mirrors generate_data.py, copied so this script runs alone)
# --------------------------------------------------------------------------
EPOCH = date(2026, 11, 1)  # the shop "opens"
CITIES = [
    ("Mumbai", "Maharashtra"), ("Pune", "Maharashtra"), ("Bengaluru", "Karnataka"),
    ("Hyderabad", "Telangana"), ("Chennai", "Tamil Nadu"), ("Delhi", "Delhi"),
    ("Kolkata", "West Bengal"), ("Ahmedabad", "Gujarat"), ("Jaipur", "Rajasthan"),
    ("Kochi", "Kerala"),
]
FIRST_NAMES = ["Aarav", "Vivaan", "Aditya", "Vihaan", "Arjun", "Sai", "Reyansh",
               "Ananya", "Diya", "Isha", "Kavya", "Meera", "Priya", "Riya",
               "Rohan", "Sneha", "Tanvi", "Neha", "Karan", "Pooja"]
LAST_NAMES = ["Sharma", "Patil", "Iyer", "Reddy", "Gupta", "Kulkarni", "Nair",
              "Mehta", "Joshi", "Desai", "Rao", "Singh", "Das", "Shah"]
PRODUCTS = [
    ("P001", "Wireless Mouse", "Electronics", "Logitech", 799.00),
    ("P002", "Mechanical Keyboard", "Electronics", "Keychron", 6499.00),
    ("P003", "USB-C Hub", "Electronics", "Anker", 2499.00),
    ("P004", "Noise Cancelling Headphones", "Electronics", "Sony", 24990.00),
    ("P005", "27-inch Monitor", "Electronics", "Dell", 18999.00),
    ("P006", "Webcam HD", "Electronics", "Logitech", 3499.00),
    ("P007", "Power Bank 20000mAh", "Electronics", "Mi", 1999.00),
    ("P008", "Smart Watch", "Electronics", "Noise", 3999.00),
    ("P009", "Running Shoes", "Fashion", "Nike", 5999.00),
    ("P010", "Denim Jacket", "Fashion", "Levis", 3499.00),
    ("P011", "Cotton T-Shirt", "Fashion", "H&M", 799.00),
    ("P012", "Leather Wallet", "Fashion", "Fossil", 2999.00),
    ("P013", "Sunglasses", "Fashion", "Ray-Ban", 7999.00),
    ("P014", "Backpack", "Fashion", "Wildcraft", 2199.00),
    ("P015", "Yoga Mat", "Sports", "Decathlon", 999.00),
    ("P016", "Dumbbell Set", "Sports", "Cockatoo", 2499.00),
    ("P017", "Cricket Bat", "Sports", "SG", 3999.00),
    ("P018", "Football", "Sports", "Nivia", 899.00),
    ("P019", "Cycling Helmet", "Sports", "Btwin", 1499.00),
    ("P020", "Badminton Racket", "Sports", "Yonex", 2799.00),
    ("P021", "Coffee Maker", "Home & Kitchen", "Philips", 4599.00),
    ("P022", "Non-stick Pan", "Home & Kitchen", "Prestige", 1299.00),
    ("P023", "Air Fryer", "Home & Kitchen", "Philips", 8999.00),
    ("P024", "Water Bottle", "Home & Kitchen", "Milton", 599.00),
    ("P025", "Bedsheet Set", "Home & Kitchen", "Bombay Dyeing", 1599.00),
    ("P026", "Desk Lamp", "Home & Kitchen", "Wipro", 1199.00),
    ("P027", "Data Engineering Book", "Books", "OReilly", 2499.00),
    ("P028", "Python Crash Course", "Books", "No Starch", 1899.00),
    ("P029", "Atomic Habits", "Books", "Penguin", 499.00),
    ("P030", "SQL Cookbook", "Books", "OReilly", 2199.00),
    ("P031", "Face Wash", "Beauty", "Cetaphil", 699.00),
    ("P032", "Sunscreen SPF 50", "Beauty", "Neutrogena", 799.00),
    ("P033", "Hair Dryer", "Beauty", "Philips", 1799.00),
    ("P034", "Perfume", "Beauty", "Davidoff", 3999.00),
    ("P035", "Board Game", "Toys", "Funskool", 1299.00),
    ("P036", "Building Blocks", "Toys", "Lego", 4999.00),
    ("P037", "Remote Control Car", "Toys", "Hot Wheels", 2499.00),
    ("P038", "Puzzle 1000 pcs", "Toys", "Ravensburger", 1499.00),
    ("P039", "Green Tea 100 bags", "Grocery", "Lipton", 449.00),
    ("P040", "Almonds 1kg", "Grocery", "Happilo", 1099.00),
]

# Rates of the built-in problems (per row)
LATE_RATE = 0.008        # yesterday's orders that arrive (with a new id) in today's file
UPDATE_RATE = 0.5        # yesterday's PENDING/SHIPPED orders that get a new status today
DUPLICATE_RATE = 0.02    # rows sent twice
INVALID_RATE = 0.0016    # invalid copies of today's orders (4 kinds)
MESSY_EMAIL_RATE = 0.002
DUPLICATE_CUSTOMER_RATE = 0.0001
ROWS_PER_FILE = 1_000_000  # gzip files are not splittable: keep each one modest


# --------------------------------------------------------------------------
# Deterministic "randomness"
# --------------------------------------------------------------------------
def u(*parts) -> F.Column:
    """A uniform number in [0, 1) from a hash of the given columns/values."""
    cols = [p if isinstance(p, F.Column) else F.lit(p) for p in parts]
    return F.pmod(F.xxhash64(*cols), F.lit(1_000_000)) / F.lit(1_000_000.0)


def pick(values, *parts) -> F.Column:
    """Pick one of `values` (repeats act as weights) with a hash of `parts`."""
    idx = F.floor(u(*parts) * len(values)).cast("int") + 1
    return F.element_at(F.array(*[F.lit(v) for v in values]), idx)


def ts(col: F.Column) -> F.Column:
    return F.date_format(col, "yyyy-MM-dd HH:mm:ss")


# --------------------------------------------------------------------------
# Volume
# --------------------------------------------------------------------------
class Volume:
    def __init__(self, orders_per_day: int, customers: int = 0):
        self.orders_per_day = int(orders_per_day)
        self.base_customers = int(customers) or max(1_000, self.orders_per_day // 10)
        self.new_customers_per_day = max(3, self.base_customers // 100)

    def orders_on(self, d: date) -> int:
        lo, hi = int(self.orders_per_day * 0.95), int(self.orders_per_day * 1.05)
        return random.Random(f"bulk-orders|{d}|{self.orders_per_day}").randint(lo, hi)

    def customers_on(self, d: date) -> int:
        return self.base_customers + max((d - EPOCH).days, 0) * self.new_customers_per_day


# --------------------------------------------------------------------------
# Products: 40 rows; price changes every 30-90 days (drives SCD Type 1)
# --------------------------------------------------------------------------
def products_df(spark: SparkSession, d: date) -> DataFrame:
    day = (d - EPOCH).days
    rows = []
    for pid, name, category, brand, base in PRODUCTS:
        r = random.Random(f"bulk-price|{pid}")
        interval, phase = r.randint(30, 90), r.randint(0, 89)
        version = (max(day, 0) + phase) // interval
        price = base if version == 0 else round(base * random.Random(f"bulk-price|{pid}|{version}").uniform(0.85, 1.15), 0) - 1
        rows.append((pid, name, category, brand, f"{price:.2f}", "true", f"{d} 00:00:00"))
    return spark.createDataFrame(rows, "product_id string, product_name string, category string, "
                                       "brand string, unit_price string, is_active string, updated_at string")


# --------------------------------------------------------------------------
# Customers: full snapshot; each customer moves city every 20-60 days (SCD Type 2)
# --------------------------------------------------------------------------
def customers_df(spark: SparkSession, d: date, vol: Volume) -> DataFrame:
    n = F.col("id")
    base, per_day = vol.base_customers, vol.new_customers_per_day
    signup = F.when(n <= base, F.date_sub(F.lit(EPOCH), (F.floor(u(n, "signup") * 671) + 30).cast("int"))) \
              .otherwise(F.date_add(F.lit(EPOCH), (F.floor((n - base - 1) / per_day) + 1).cast("int")))
    start = F.greatest(F.col("signup_date"), F.lit(EPOCH))
    interval = (F.floor(u(n, "move-interval") * 41) + 20).cast("int")       # 20..60 days
    phase = F.floor(u(n, "move-phase") * F.col("interval")).cast("int")
    city_idx = F.floor(u(n, F.col("version"), "city") * len(CITIES)).cast("int") + 1

    df = (spark.range(1, vol.customers_on(d) + 1)
          .withColumn("signup_date", signup)
          .withColumn("interval", interval)
          .withColumn("phase", phase)
          .withColumn("days", F.datediff(F.lit(d), start))
          .withColumn("version", F.floor((F.col("days") + F.col("phase")) / F.col("interval")).cast("int"))
          .withColumn("first_name", pick(FIRST_NAMES, n, "first"))
          .withColumn("last_name", pick(LAST_NAMES, n, "last"))
          .withColumn("city_state", F.element_at(F.array(*[F.struct(F.lit(c).alias("c"), F.lit(s).alias("s")) for c, s in CITIES]), city_idx))
          .withColumn("moved_on", F.date_add(start, (F.col("version") * F.col("interval") - F.col("phase")).cast("int")))
          .withColumn("updated_at", F.when(F.col("version") > 0, F.concat(F.col("moved_on").cast("string"), F.lit(" 08:00:00")))
                                     .otherwise(F.concat(F.col("signup_date").cast("string"), F.lit(" 09:00:00"))))
          .withColumn("email", F.concat(F.lower("first_name"), F.lit("."), F.lower("last_name"), n.cast("string"), F.lit("@example.com")))
          .withColumn("email", F.when(u(n, d.isoformat(), "messy-email") < MESSY_EMAIL_RATE,
                                      F.concat(F.lit("  "), F.upper("email"), F.lit(" "))).otherwise(F.col("email")))
          .select(F.concat(F.lit("C"), F.lpad(n.cast("string"), 7, "0")).alias("customer_id"),
                  "first_name", "last_name", "email",
                  F.concat(F.lit("+91-9"), (F.floor(u(n, "phone") * 900_000_000) + 100_000_000).cast("string")).alias("phone"),
                  F.col("city_state.c").alias("city"), F.col("city_state.s").alias("state"),
                  F.lit("India").alias("country"),
                  F.col("signup_date").cast("string").alias("signup_date"), "updated_at"))
    dupes = df.where(u(F.col("customer_id"), d.isoformat(), "dup-customer") < DUPLICATE_CUSTOMER_RATE)
    return df.unionByName(dupes)


# --------------------------------------------------------------------------
# Orders
# --------------------------------------------------------------------------
def base_orders(spark: SparkSession, d: date, vol: Volume) -> DataFrame:
    """The clean orders placed on day d (no duplicates, no late data, no updates)."""
    ds = d.isoformat()
    i = F.col("id")
    prices = F.broadcast(products_df(spark, d).select("product_id", F.col("unit_price").cast("double").alias("price")))
    pids = [p[0] for p in PRODUCTS]
    placed = F.to_timestamp(F.lit(f"{ds} 00:00:00")) + F.make_interval(secs=F.floor(u(ds, i, "time") * 86_400))
    df = (spark.range(1, vol.orders_on(d) + 1)
          .withColumn("product_id", pick(pids, ds, i, "product"))
          .join(prices, "product_id")
          .withColumn("quantity", pick([1] * 60 + [2] * 20 + [3] * 10 + [4] * 6 + [5] * 4, ds, i, "qty").cast("int"))
          .withColumn("discount_rate", pick([0.0, 0.0, 0.0, 0.05, 0.10, 0.15], ds, i, "discount"))
          .withColumn("placed", placed))
    return df.select(
        F.concat(F.lit(f"ORD-{d:%Y%m%d}-"), F.lpad(i.cast("string"), 8, "0")).alias("order_id"),
        F.concat(F.lit("C"), F.lpad((F.floor(u(ds, i, "customer") * vol.customers_on(d)) + 1).cast("string"), 7, "0")).alias("customer_id"),
        "product_id",
        ts(F.col("placed")).alias("order_timestamp"),
        "quantity",
        F.col("price").alias("unit_price"),
        F.round(F.col("price") * F.col("quantity") * F.col("discount_rate"), 2).alias("discount_amount"),
        pick(["COMPLETED"] * 6 + ["SHIPPED"] * 2 + ["PENDING"] * 2 + ["CANCELLED"], ds, i, "status").alias("order_status"),
        pick(["CARD", "UPI", "UPI", "NET_BANKING", "WALLET", "COD"], ds, i, "payment").alias("payment_method"),
        ts(F.col("placed") + F.make_interval(mins=F.floor(u(ds, i, "upd") * 30) + 1)).alias("updated_at"),
        i.alias("seq"),
    )


def orders_df(spark: SparkSession, d: date, vol: Volume) -> DataFrame:
    ds, y = d.isoformat(), d - timedelta(days=1)
    today = base_orders(spark, d, vol)
    yesterday = base_orders(spark, y, vol)

    # 1. Late orders: placed yesterday, delivered only in today's file (new id)
    late = (yesterday.where(u(ds, F.col("seq"), "late") < LATE_RATE)
            .withColumn("order_id", F.concat(F.lit(f"ORD-{y:%Y%m%d}-L"), F.lpad(F.col("seq").cast("string"), 7, "0"))))

    # 2. Status updates of yesterday's PENDING / SHIPPED orders
    new_status = F.when(F.col("order_status") == "SHIPPED", F.lit("COMPLETED")) \
                  .otherwise(F.when(u(ds, F.col("seq"), "new-status") < 0.5, F.lit("SHIPPED")).otherwise(F.lit("CANCELLED")))
    updates = (yesterday.where(F.col("order_status").isin("PENDING", "SHIPPED") & (u(ds, F.col("seq"), "update") < UPDATE_RATE))
               .withColumn("order_status", new_status)
               .withColumn("updated_at", ts(F.to_timestamp(F.lit(f"{ds} 00:00:00"))
                                            + F.make_interval(hours=F.floor(u(ds, F.col("seq"), "upd-hour") * 15) + 6))))

    all_rows = today.unionByName(late).unionByName(updates)

    # 3. Exact duplicates (the source sends some rows twice)
    dupes = all_rows.where(u(ds, F.col("order_id"), F.col("updated_at"), "dup") < DUPLICATE_RATE)

    # 4. Invalid copies of today's orders, one of 4 defects each
    kind = F.floor(u(ds, F.col("seq"), "bad-kind") * 4).cast("int")
    bad_id = F.regexp_replace("order_id", "^ORD-", "ORD-BAD-")
    bad = (today.where(u(ds, F.col("seq"), "bad") < INVALID_RATE)
           .withColumn("order_id", F.when(kind == 3, F.lit(None).cast("string")).otherwise(bad_id))
           .withColumn("customer_id", F.when(kind == 0, F.lit(None).cast("string")).otherwise(F.col("customer_id")))
           .withColumn("quantity", F.when(kind == 1, F.lit(-2)).otherwise(F.col("quantity")))
           .withColumn("order_status", F.when(kind == 2, F.lit("UNKNOWN")).otherwise(F.col("order_status"))))

    return all_rows.unionByName(dupes).unionByName(bad).drop("seq")


# --------------------------------------------------------------------------
# Output
# --------------------------------------------------------------------------
def write_day(spark: SparkSession, d: date, vol: Volume, root: str, put_text) -> dict:
    """Write one day's three datasets, then the manifest (last). Returns the manifest."""
    part = f"ingest_date={d.isoformat()}"
    datasets = {
        "orders": (orders_df(spark, d, vol), "json"),
        "customers": (customers_df(spark, d, vol), "csv"),
        "products": (products_df(spark, d), "csv"),
    }
    entries = []
    for name, (df, fmt) in datasets.items():
        df = df.persist()
        rows = df.count()
        files = max(1, math.ceil(rows / ROWS_PER_FILE))
        writer = df.repartition(files).write.mode("overwrite").option("compression", "gzip")
        path = f"{root}/raw/{name}/{part}"
        if fmt == "json":
            writer.json(path)
        else:
            writer.option("header", "true").csv(path)
        df.unpersist()
        entries.append({"prefix": f"raw/{name}/{part}/", "format": f"{fmt}.gz", "files": files, "rows": rows})
        print(f"{d} {name}: {rows:,} rows in {files} file(s)")
    manifest = {"ingest_date": d.isoformat(), "generator": "bulk_generate_spark",
                "orders_per_day": vol.orders_per_day, "files": entries}
    put_text(f"control/manifests/{part}/manifest.json", json.dumps(manifest, indent=2))
    return manifest


def run(spark: SparkSession, start: date, end: date, vol: Volume, root: str, put_text) -> None:
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.sparkContext._jsc.hadoopConfiguration().set("mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
    d = start
    while d <= end:
        write_day(spark, d, vol, root, put_text)
        d += timedelta(days=1)


def parse_date(value: str) -> date:
    return datetime.strptime(value, "%Y-%m-%d").date()


def main_glue() -> None:
    import boto3
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET", "START_DATE"])
    optional = {}
    for name in ("END_DATE", "ORDERS_PER_DAY", "CUSTOMERS"):
        if f"--{name}" in sys.argv:
            optional[name] = getResolvedOptions(sys.argv, [name])[name]
    glue_context = GlueContext(SparkContext.getOrCreate())
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)
    bucket = args["BUCKET"]
    s3 = boto3.client("s3")

    def put_text(key: str, body: str) -> None:
        s3.put_object(Bucket=bucket, Key=key, Body=body.encode("utf-8"))

    start = parse_date(args["START_DATE"])
    end = parse_date(optional.get("END_DATE") or args["START_DATE"])
    vol = Volume(int(optional.get("ORDERS_PER_DAY") or 1_000_000), int(optional.get("CUSTOMERS") or 0))
    run(glue_context.spark_session, start, end, vol, f"s3://{bucket}", put_text)
    job.commit()


def main_local() -> None:
    import argparse
    import os

    p = argparse.ArgumentParser(description="Bulk e-commerce data generator (PySpark)")
    p.add_argument("--start-date", required=True, type=parse_date)
    p.add_argument("--end-date", type=parse_date)
    p.add_argument("--orders-per-day", type=int, default=1_000_000)
    p.add_argument("--customers", type=int, default=0, help="opening-day customers (default orders/10)")
    p.add_argument("--output-dir", required=True)
    a = p.parse_args()
    root = os.path.abspath(a.output_dir)

    def put_text(key: str, body: str) -> None:
        path = os.path.join(root, key)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(body)

    spark = SparkSession.builder.appName("bulk_generate_spark").getOrCreate()
    run(spark, a.start_date, a.end_date or a.start_date, Volume(a.orders_per_day, a.customers), root, put_text)
    spark.stop()


if __name__ == "__main__":
    try:
        import awsglue  # noqa: F401  (present only inside AWS Glue)
        ON_GLUE = True
    except ImportError:
        ON_GLUE = False
    main_glue() if ON_GLUE else main_local()
