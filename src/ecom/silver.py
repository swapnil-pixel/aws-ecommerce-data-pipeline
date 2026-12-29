"""
Task 2: build_silver. Clean, typed, validated, de-duplicated data for one delivery day.

For each dataset, rows that break a rule go to silver.quarantine with the reason
(the first rule they fail); the rest are de-duplicated and written to their silver
table. Every silver table carries `ingest_date` and is written with replaceWhere on
that day, so a re-run replaces the day instead of adding to it.

Checks written to ops.dq_results / ops.reconciliation:
    quarantine rate <= 1% per dataset                     BLOCK
    duplicate rate <= 5%                                   WARN
    order lines point to a product in today's snapshot     WARN
    R3 bronze rows = silver rows + quarantined + duplicates BLOCK
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from common import (BlockingCheckFailed, Ctx, failed_blocks, record_checks, record_recon,
                    replace_where, row_hash, start, ts_col)
from ingest import ITEMS_SCHEMA

ORDER_STATUSES = ["PLACED", "SHIPPED", "DELIVERED", "CANCELLED"]
PAYMENT_STATUSES = ["CAPTURED", "FAILED", "REFUNDED"]
SHIPMENT_STATUSES = ["PACKED", "SHIPPED", "DELIVERED"]
EVENT_TYPES = ["page_view", "add_to_cart", "checkout_start", "purchase"]
MONEY = "decimal(14,2)"
AUDIT = ["_ingest_date", "_source_file", "_loaded_at", "_rescued_data", "ingest_date"]


class Day:
    """Collects quarantined rows and check results while building one day."""

    def __init__(self, ctx: Ctx):
        self.ctx = ctx
        self.quarantine = []
        self.checks = []
        self.recon = []

    def bronze(self, dataset: str) -> DataFrame:
        return (self.ctx.spark.table(self.ctx.t("bronze", f"{dataset}_raw"))
                .where(F.col("_ingest_date") == F.lit(self.ctx.ds).cast("date")))

    def split(self, dataset: str, raw: DataFrame, typed: DataFrame, reason) -> DataFrame:
        """Tag each row with the first rule it breaks; keep the bad ones aside."""
        original = [c for c in raw.columns if c not in AUDIT and c in typed.columns]
        tagged = typed.withColumn("_reason", reason).withColumn("_record", F.to_json(F.struct(*original)))
        self.quarantine.append(tagged.where(F.col("_reason").isNotNull()).select(
            F.lit(self.ctx.run_id).alias("run_id"), F.lit(self.ctx.ds).cast("date").alias("ingest_date"),
            F.lit(dataset).alias("dataset"), F.col("_reason").alias("reason"), F.col("_record").alias("record")))
        return tagged.where(F.col("_reason").isNull()).drop("_reason", "_record")

    def account(self, dataset: str, bronze_n: int, valid_n: int, kept_n: int, table: str) -> None:
        """Quarantine rate, duplicate rate and the R3 balance for one dataset."""
        bad_n = bronze_n - valid_n
        dup_n = valid_n - kept_n
        written = self.ctx.spark.table(table).where(F.col("ingest_date") == F.lit(self.ctx.ds).cast("date")).count()
        rate = bad_n / bronze_n if bronze_n else 0.0
        self.checks += [
            {"layer": "silver", "table": dataset, "check": "quarantine rate <= 1%", "rows_checked": bronze_n,
             "rows_failed": bad_n, "severity": "BLOCK", "passed": rate <= 0.01, "detail": f"{rate:.4%}"},
            {"layer": "silver", "table": dataset, "check": "duplicate rate <= 5%", "rows_checked": valid_n,
             "rows_failed": dup_n, "severity": "WARN", "passed": (dup_n / valid_n if valid_n else 0) <= 0.05},
        ]
        self.recon.append({"check_id": "R3", "description": f"{dataset}: bronze = silver + quarantined + duplicates",
                           "expected": bronze_n, "actual": written + bad_n + dup_n, "tolerance": 0})
        self.checks.append({"layer": "silver", "table": dataset, "check": "R3 nothing lost bronze -> silver",
                            "rows_checked": bronze_n, "rows_failed": abs(bronze_n - (written + bad_n + dup_n)),
                            "severity": "BLOCK", "passed": bronze_n == written + bad_n + dup_n})
        print(f"silver {dataset:<12} bronze {bronze_n:>10,}  kept {written:>10,}  quarantined {bad_n:>7,}  duplicates {dup_n:>7,}")


def latest(df: DataFrame, key, order_col: str) -> DataFrame:
    keys = key if isinstance(key, list) else [key]
    w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def write(day: Day, df: DataFrame, name: str, cluster_by=None) -> str:
    table = day.ctx.t("silver", name)
    df = df.withColumn("ingest_date", F.lit(day.ctx.ds).cast("date"))
    replace_where(day.ctx, df, table, f"ingest_date = DATE'{day.ctx.ds}'", cluster_by)
    return table


# --------------------------------------------------------------------------
# Reference snapshots first (orders need the FX list to validate currencies)
# --------------------------------------------------------------------------
def build_fx(day: Day) -> list:
    raw = day.bronze("fx_rates")
    fx = raw.select(F.to_date("rate_date").alias("rate_date"), F.upper(F.trim("currency")).alias("currency"),
                    F.col("inr_per_unit").cast("decimal(12,4)").alias("inr_per_unit"))
    fx = fx.unionByName(day.ctx.spark.createDataFrame([(day.ctx.d, "INR", 1)], "rate_date date, currency string, inr_per_unit int")
                        .withColumn("inr_per_unit", F.col("inr_per_unit").cast("decimal(12,4)")))
    write(day, fx, "fx_rates")
    return [r["currency"] for r in fx.select("currency").distinct().collect()]


def build_customers(day: Day) -> None:
    raw = day.bronze("customers")
    typed = raw.select(
        F.trim("customer_id").alias("customer_id"), F.trim("first_name").alias("first_name"),
        F.trim("last_name").alias("last_name"), F.lower(F.trim("email")).alias("email"), F.trim("phone").alias("phone"),
        F.trim("city").alias("city"), F.trim("state").alias("state"), F.trim("country").alias("country"),
        F.trim("loyalty_tier").alias("loyalty_tier"), F.to_date("signup_date").alias("signup_date"),
        (F.lower(F.trim("marketing_opt_in")) == "true").alias("marketing_opt_in"),
        ts_col("updated_at").alias("updated_at"), *[F.col(c) for c in raw.columns if c not in AUDIT and c not in (
            "customer_id", "first_name", "last_name", "email", "phone", "city", "state", "country", "loyalty_tier",
            "signup_date", "marketing_opt_in", "updated_at")])
    valid = day.split("customers", raw, typed, F.when(F.col("customer_id").isNull(), "missing customer_id"))
    kept = (latest(valid, "customer_id", "updated_at")
            .withColumn("record_hash", row_hash("city", "state", "country", "loyalty_tier"))      # SCD Type 2 columns
            .withColumn("type1_hash", row_hash("first_name", "last_name", "email", "phone")))     # Type 1 columns
    table = write(day, kept, "customers_snapshot", ["customer_id"])
    bad_email = day.ctx.spark.table(table).where(F.col("ingest_date") == F.lit(day.ctx.ds).cast("date")) \
                   .where(~F.col("email").rlike(r"^[^@\s]+@[^@\s]+\.[a-z]+$")).count()
    day.checks.append({"layer": "silver", "table": "customers_snapshot", "check": "email format", "rows_failed": bad_email,
                       "severity": "WARN", "passed": bad_email == 0})
    day.account("customers", raw.count(), valid.count(), kept.count(), table)


def build_products(day: Day) -> None:
    raw = day.bronze("products")
    typed = raw.select(
        F.trim("product_id").alias("product_id"), F.trim("product_name").alias("product_name"),
        F.trim("category").alias("category"), F.trim("sub_category").alias("sub_category"), F.trim("brand").alias("brand"),
        F.col("unit_price").cast(MONEY).alias("unit_price_inr"), F.col("cost_price").cast(MONEY).alias("cost_price_inr"),
        (F.lower(F.trim("is_active")) == "true").alias("is_active"), F.to_date("launched_date").alias("launched_date"),
        ts_col("updated_at").alias("updated_at"))
    reason = (F.when(F.col("product_id").isNull(), "missing product_id")
               .when(F.col("unit_price_inr").isNull() | (F.col("unit_price_inr") < 0), "invalid price"))
    valid = day.split("products", raw, typed, reason)
    kept = latest(valid, "product_id", "updated_at").withColumn(
        "record_hash", row_hash("product_name", "category", "sub_category", "brand", "unit_price_inr", "cost_price_inr", "is_active"))
    day.account("products", raw.count(), valid.count(), kept.count(), write(day, kept, "products_snapshot"))


def build_small(day: Day) -> None:
    coupons = day.bronze("coupons").select(
        F.upper(F.trim("coupon_code")).alias("coupon_code"), F.col("discount_pct").cast("int").alias("discount_pct"),
        F.col("min_order_value_inr").cast(MONEY).alias("min_order_value_inr"),
        F.to_date("valid_from").alias("valid_from"), F.to_date("valid_to").alias("valid_to"))
    write(day, coupons, "coupons")
    raw = day.bronze("inventory")
    inv = raw.select(
        F.to_date("snapshot_date").alias("snapshot_date"), F.trim("product_id").alias("product_id"),
        F.trim("warehouse_id").alias("warehouse_id"), F.trim("warehouse_city").alias("warehouse_city"),
        F.trim("region").alias("region"), F.col("stock_on_hand").cast("int").alias("stock_on_hand"),
        F.col("reorder_level").cast("int").alias("reorder_level")).withColumn("is_suspect", F.col("stock_on_hand") < 0)
    table = write(day, inv, "inventory")
    negative = day.ctx.spark.table(table).where(F.col("ingest_date") == F.lit(day.ctx.ds).cast("date")).where("is_suspect").count()
    day.checks.append({"layer": "silver", "table": "inventory", "check": "no negative stock", "rows_failed": negative,
                       "severity": "WARN", "passed": negative == 0})


# --------------------------------------------------------------------------
# Events
# --------------------------------------------------------------------------
def build_orders(day: Day, currencies: list) -> None:
    raw = day.bronze("orders")
    gift = F.col("gift_wrap").cast("boolean") if "gift_wrap" in raw.columns else F.lit(None).cast("boolean")
    typed = raw.select(
        F.trim("order_id").alias("order_id"), F.trim("customer_id").alias("customer_id"),
        ts_col("order_ts").alias("order_ts"), F.upper(F.trim("currency")).alias("currency"),
        F.lower(F.trim("channel")).alias("channel"), F.lower(F.trim("device")).alias("device"),
        F.upper(F.trim("coupon_code")).alias("coupon_code"), F.upper(F.trim("status")).alias("status"),
        ts_col("updated_at").alias("updated_at"), F.from_json("items", ITEMS_SCHEMA).alias("items"),
        gift.alias("gift_wrap"))
    future = F.date_add(F.lit(day.ctx.ds).cast("date"), 2)
    reason = (F.when(F.col("order_id").isNull(), "missing order_id")
               .when(F.col("customer_id").isNull(), "missing customer_id")
               .when(F.col("order_ts").isNull(), "invalid order_ts")
               .when(F.to_date("order_ts") > future, "order_ts in the future")
               .when(~F.col("status").isin(ORDER_STATUSES), "unknown status")
               .when(~F.col("currency").isin(currencies), "unknown currency")
               .when(F.col("items").isNull() | (F.size("items") == 0), "no items")
               .when(F.exists("items", lambda i: i["quantity"].isNull() | (i["quantity"] <= 0)), "quantity must be positive")
               .when(F.exists("items", lambda i: i["unit_price"].isNull() | (i["unit_price"] < 0)), "invalid unit_price")
               .when(F.exists("items", lambda i: i["product_id"].isNull()), "missing product_id"))
    valid = day.split("orders", raw, typed, reason)
    kept = latest(valid.dropDuplicates(), "order_id", "updated_at")   # exact copies, then newest version wins
    header = kept.select(
        "order_id", "customer_id", "order_ts", F.to_date("order_ts").alias("order_date"), "currency", "channel", "device",
        "coupon_code", "status", "updated_at", "gift_wrap", F.size("items").alias("n_lines"),
        F.aggregate("items", F.lit(0.0).cast("double"),
                    lambda acc, i: acc + i["quantity"] * i["unit_price"] - i["discount"]).cast(MONEY).alias("order_amount"))
    table = write(day, header, "orders", ["order_date"])
    lines = kept.select("order_id", "customer_id", "order_ts", "currency", "channel", "coupon_code", "status",
                        "updated_at", F.explode("items").alias("i")).select(
        "order_id", F.col("i.line_no").alias("line_no"), F.col("i.product_id").alias("product_id"),
        F.col("i.quantity").alias("quantity"), F.col("i.unit_price").cast(MONEY).alias("unit_price"),
        F.col("i.discount").cast(MONEY).alias("discount"),
        (F.col("i.quantity") * F.col("i.unit_price") - F.col("i.discount")).cast(MONEY).alias("line_amount"),
        "currency", "customer_id", "order_ts", F.to_date("order_ts").alias("order_date"), "channel", "coupon_code",
        "status", "updated_at")
    items_table = write(day, lines, "order_items", ["order_date", "product_id"])
    day.account("orders", raw.count(), valid.count(), kept.count(), table)

    products = day.ctx.spark.table(day.ctx.t("silver", "products_snapshot")).where(
        F.col("ingest_date") == F.lit(day.ctx.ds).cast("date")).select("product_id")
    today_lines = day.ctx.spark.table(items_table).where(F.col("ingest_date") == F.lit(day.ctx.ds).cast("date"))
    unknown = today_lines.join(products, "product_id", "left_anti").count()
    day.checks.append({"layer": "silver", "table": "order_items", "check": "product exists in today's snapshot",
                       "rows_checked": today_lines.count(), "rows_failed": unknown, "severity": "WARN", "passed": unknown == 0})


def build_payments(day: Day, currencies: list) -> None:
    raw = day.bronze("payments")
    typed = raw.select(
        F.trim("payment_id").alias("payment_id"), F.trim("order_id").alias("order_id"),
        F.col("attempt_no").cast("int").alias("attempt_no"), F.upper(F.trim("method")).alias("method"),
        F.col("amount").cast(MONEY).alias("amount"), F.upper(F.trim("currency")).alias("currency"),
        F.upper(F.trim("status")).alias("status"), F.col("failure_reason"), ts_col("event_ts").alias("event_ts"))
    reason = (F.when(F.col("payment_id").isNull() | F.col("order_id").isNull(), "missing id")
               .when(F.col("amount").isNull() | (F.col("amount") < 0), "invalid amount")
               .when(~F.col("currency").isin(currencies), "unknown currency")
               .when(~F.col("status").isin(PAYMENT_STATUSES), "unknown status"))
    valid = day.split("payments", raw, typed, reason)
    kept = latest(valid.dropDuplicates(), "payment_id", "event_ts").withColumn("event_date", F.to_date("event_ts"))
    day.account("payments", raw.count(), valid.count(), kept.count(), write(day, kept, "payments"))


def build_shipments(day: Day) -> None:
    raw = day.bronze("shipments")
    typed = raw.select(
        F.trim("shipment_id").alias("shipment_id"), F.trim("order_id").alias("order_id"),
        F.trim("warehouse_id").alias("warehouse_id"), F.trim("carrier").alias("carrier"),
        F.upper(F.trim("status")).alias("status"), ts_col("status_ts").alias("status_ts"),
        F.to_date("promised_delivery_date").alias("promised_delivery_date"))
    reason = (F.when(F.col("shipment_id").isNull() | F.col("order_id").isNull(), "missing id")
               .when(~F.col("status").isin(SHIPMENT_STATUSES), "unknown status")
               .when(F.col("status_ts").isNull(), "invalid status_ts"))
    valid = day.split("shipments", raw, typed, reason)
    events = valid.dropDuplicates()
    # one row per shipment for the day: each status's time in its own column
    kept = events.groupBy("shipment_id", "order_id", "warehouse_id", "carrier", "promised_delivery_date").agg(
        F.max(F.when(F.col("status") == "PACKED", F.col("status_ts"))).alias("packed_ts"),
        F.max(F.when(F.col("status") == "SHIPPED", F.col("status_ts"))).alias("shipped_ts"),
        F.max(F.when(F.col("status") == "DELIVERED", F.col("status_ts"))).alias("delivered_ts"))
    table = write(day, kept, "shipments")
    # here duplicates are collapsed AND statuses are pivoted, so the balance is counted in events
    bronze_n, valid_n, events_n = raw.count(), valid.count(), events.count()
    bad_n, dup_n = bronze_n - valid_n, valid_n - events_n
    written_events = (day.ctx.spark.table(table).where(F.col("ingest_date") == F.lit(day.ctx.ds).cast("date"))
                      .select(F.sum(F.col("packed_ts").isNotNull().cast("int") + F.col("shipped_ts").isNotNull().cast("int")
                                    + F.col("delivered_ts").isNotNull().cast("int"))).first()[0] or 0)
    day.recon.append({"check_id": "R3", "description": "shipments: bronze events = silver events + quarantined + duplicates",
                      "expected": bronze_n, "actual": written_events + bad_n + dup_n, "tolerance": 0})
    day.checks += [
        {"layer": "silver", "table": "shipments", "check": "quarantine rate <= 1%", "rows_checked": bronze_n,
         "rows_failed": bad_n, "severity": "BLOCK", "passed": (bad_n / bronze_n if bronze_n else 0) <= 0.01},
        {"layer": "silver", "table": "shipments", "check": "R3 nothing lost bronze -> silver", "rows_checked": bronze_n,
         "rows_failed": abs(bronze_n - (written_events + bad_n + dup_n)), "severity": "BLOCK",
         "passed": bronze_n == written_events + bad_n + dup_n}]
    print(f"silver shipments     bronze {bronze_n:>10,}  events kept {written_events:>8,}  quarantined {bad_n:>7,}  duplicates {dup_n:>7,}")


def build_returns(day: Day, currencies: list) -> None:
    raw = day.bronze("returns")
    typed = raw.select(
        F.trim("return_id").alias("return_id"), F.trim("order_id").alias("order_id"),
        F.col("line_no").cast("int").alias("line_no"), F.trim("product_id").alias("product_id"),
        F.col("quantity_returned").cast("int").alias("quantity_returned"), F.upper(F.trim("reason")).alias("reason"),
        F.col("refund_amount").cast(MONEY).alias("refund_amount"), F.upper(F.trim("currency")).alias("currency"),
        F.upper(F.trim("status")).alias("status"), ts_col("return_ts").alias("return_ts"))
    rule = (F.when(F.col("return_id").isNull() | F.col("order_id").isNull(), "missing id")
             .when(F.col("quantity_returned").isNull() | (F.col("quantity_returned") <= 0), "quantity must be positive")
             .when(F.col("refund_amount").isNull() | (F.col("refund_amount") < 0), "invalid refund")
             .when(~F.col("currency").isin(currencies), "unknown currency"))
    valid = day.split("returns", raw, typed, rule)
    kept = latest(valid.dropDuplicates(), "return_id", "return_ts").withColumn("return_date", F.to_date("return_ts"))
    day.account("returns", raw.count(), valid.count(), kept.count(), write(day, kept, "returns"))


def build_web_events(day: Day) -> None:
    raw = day.bronze("clickstream")
    typed = raw.select(
        F.trim("event_id").alias("event_id"), F.trim("visitor_id").alias("visitor_id"),
        F.trim("customer_id").alias("customer_id"), F.lower(F.trim("event_type")).alias("event_type"),
        F.col("page_url"), F.trim("product_id").alias("product_id"), F.trim("order_id").alias("order_id"),
        ts_col("event_ts").alias("event_ts"), F.lower(F.trim("device")).alias("device"), F.col("user_agent"))
    reason = (F.when(F.col("event_id").isNull() | F.col("visitor_id").isNull(), "missing id")
               .when(F.col("event_ts").isNull(), "invalid event_ts")
               .when(~F.col("event_type").isin(EVENT_TYPES), "unknown event_type"))
    valid = day.split("clickstream", raw, typed, reason)
    kept = (latest(valid, "event_id", "event_ts")
            .withColumn("is_bot", F.lower(F.col("user_agent")).contains("bot"))
            .withColumn("event_date", F.to_date("event_ts")))
    day.account("clickstream", raw.count(), valid.count(), kept.count(), write(day, kept, "web_events", ["event_date", "visitor_id"]))


def run(ctx: Ctx) -> None:
    start(ctx)
    day = Day(ctx)
    currencies = build_fx(day)
    build_customers(day)
    build_products(day)
    build_small(day)
    build_orders(day, currencies)
    build_payments(day, currencies)
    build_shipments(day)
    build_returns(day, currencies)
    build_web_events(day)

    q = day.quarantine[0]
    for frame in day.quarantine[1:]:
        q = q.unionByName(frame)
    replace_where(ctx, q, ctx.t("silver", "quarantine"), f"ingest_date = DATE'{ctx.ds}'")

    record_recon(ctx, day.recon)
    record_checks(ctx, day.checks)
    blocks = failed_blocks(day.checks)
    if blocks:
        raise BlockingCheckFailed("; ".join(b["check"] + " on " + b["table"] for b in blocks))
    print(f"build_silver {ctx.ds}: OK")


if __name__ == "__main__":
    run(Ctx.from_args())
