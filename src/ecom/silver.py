"""
Task 2: build_silver. Clean, typed, checked, de-duplicated data for one delivery day.

For each dataset the same 5 steps:
    1. read today's bronze rows (all text)
    2. type and clean: text -> date / timestamp / number, trim spaces, upper/lower case
    3. check each row against rules; a row that breaks a rule goes to silver.quarantine
       with the reason (the FIRST rule it breaks) and its original values
    4. remove duplicates (keep the newest version of each key)
    5. write the day to its silver table (replaceWhere ingest_date = today, so a re-run
       replaces the day instead of adding it twice)

Checks written to ops.dq_results / ops.reconciliation:
    quarantine rate <= 1% per dataset                        BLOCK
    duplicate rate <= 5%                                     WARN
    email format, no negative stock                          WARN
    order lines point to a product in today's snapshot       WARN
    R3 bronze rows = silver rows + quarantined + duplicates  BLOCK
"""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from common import (Ctx, check, ctx_from_args, read_day, recon, record_checks, record_recon, replace_where,
                    row_hash, start, stop_if_blocked, ts_col)
from ingest import ITEMS_SCHEMA

ORDER_STATUSES = ["PLACED", "SHIPPED", "DELIVERED", "CANCELLED"]
PAYMENT_STATUSES = ["CAPTURED", "FAILED", "REFUNDED"]
SHIPMENT_STATUSES = ["PACKED", "SHIPPED", "DELIVERED"]
EVENT_TYPES = ["page_view", "add_to_cart", "checkout_start", "purchase"]
MONEY = "decimal(14,2)"
AUDIT_COLUMNS = ["_ingest_date", "_source_file", "_loaded_at", "_rescued_data", "ingest_date"]


# --------------------------------------------------------------------------
# Helpers used by every dataset
# --------------------------------------------------------------------------
def split_bad_rows(ctx: Ctx, results: dict, dataset: str, raw: DataFrame, typed: DataFrame,
                   reason: Column) -> DataFrame:
    """`reason` gives the first rule a row breaks, or NULL if it breaks none.
    Bad rows are kept aside for silver.quarantine; the good rows are returned."""
    # the columns that came from the file (not our audit columns): kept as the bad row's original values
    original_columns = []
    for c in raw.columns:
        if c not in AUDIT_COLUMNS and c in typed.columns:
            original_columns.append(c)
    # _reason = which rule the row breaks (NULL = none); _record = the row as JSON text
    tagged = typed.withColumn("_reason", reason)
    tagged = tagged.withColumn("_record", F.to_json(F.struct(*original_columns)))
    # bad rows -> the shape of silver.quarantine; collected now, written at the end of the task
    bad = tagged.where(F.col("_reason").isNotNull()).select(
        F.lit(ctx.run_id).alias("run_id"),
        F.lit(ctx.ds).cast("date").alias("ingest_date"),
        F.lit(dataset).alias("dataset"),
        F.col("_reason").alias("reason"),
        F.col("_record").alias("record"))
    results["quarantine"].append(bad)
    # good rows continue, without the two helper columns
    return tagged.where(F.col("_reason").isNull()).drop("_reason", "_record")


def keep_latest(df: DataFrame, keys: list, order_column: str) -> DataFrame:
    """Keep one row per key: the one with the largest `order_column` (the newest version).
    row_number() numbers the rows of each key from newest (1) to oldest."""
    # a window = the rows of one key, sorted newest first
    newest_first = Window.partitionBy(*keys).orderBy(F.col(order_column).desc_nulls_last())
    numbered = df.withColumn("_rn", F.row_number().over(newest_first))
    return numbered.where("_rn = 1").drop("_rn")


def write_silver(ctx: Ctx, df: DataFrame, name: str, cluster_by: list = None) -> str:
    """Write today's rows to silver.<name> (replacing today's rows if they exist)."""
    table = ctx.t("silver", name)
    # every silver row says which delivery day it came from
    df = df.withColumn("ingest_date", F.lit(ctx.ds).cast("date"))
    replace_where(ctx, df, table, f"ingest_date = DATE'{ctx.ds}'", cluster_by)
    return table


def count_and_check(ctx: Ctx, results: dict, dataset: str, bronze_n: int, valid_n: int, kept_n: int,
                    table: str) -> None:
    """Quarantine rate, duplicate rate, and R3: every bronze row is either written,
    quarantined or a removed duplicate - none is lost."""
    bad_n = bronze_n - valid_n
    # bad = failed a rule; duplicates = valid rows removed by de-duplication
    duplicate_n = valid_n - kept_n
    # count what really landed in the silver table today
    written_n = read_day(ctx, "silver", table.split(".")[-1]).count()
    if bronze_n:
        bad_rate = bad_n / bronze_n
    else:
        bad_rate = 0.0
    if valid_n:
        duplicate_rate = duplicate_n / valid_n
    else:
        duplicate_rate = 0
    # BLOCK if more than 1% of the rows are bad: the file is probably broken
    results["checks"].append(check("silver", dataset, "quarantine rate <= 1%", bad_n, rows_checked=bronze_n,
                                   passed=bad_rate <= 0.01, detail=f"{bad_rate:.4%}"))
    results["checks"].append(check("silver", dataset, "duplicate rate <= 5%", duplicate_n, "WARN",
                                   rows_checked=valid_n, passed=duplicate_rate <= 0.05))
    # R3: every bronze row must be written, quarantined or a removed duplicate
    accounted = written_n + bad_n + duplicate_n
    results["recon"].append(recon("R3", f"{dataset}: bronze = silver + quarantined + duplicates", bronze_n, accounted))
    results["checks"].append(check("silver", dataset, "R3 nothing lost bronze -> silver", abs(bronze_n - accounted),
                                   rows_checked=bronze_n, passed=bronze_n == accounted))
    print(f"silver {dataset:<12} bronze {bronze_n:>10,}  kept {written_n:>10,}  "
          f"quarantined {bad_n:>7,}  duplicates {duplicate_n:>7,}")


# --------------------------------------------------------------------------
# Reference data first (orders need the list of known currencies)
# --------------------------------------------------------------------------
def build_fx(ctx: Ctx, results: dict) -> list:
    """Today's currency rates (+ INR = 1). Returns the list of known currencies."""
    # today's currency rates, as delivered (text) -> typed
    raw = read_day(ctx, "bronze", "fx_rates_raw", "_ingest_date")
    fx = raw.select(F.to_date("rate_date").alias("rate_date"),
                    F.upper(F.trim("currency")).alias("currency"),
                    F.col("inr_per_unit").cast("decimal(12,4)").alias("inr_per_unit"))
    # the file has no INR row: add INR = 1, so INR amounts also find a rate
    inr = ctx.spark.createDataFrame([(ctx.d, "INR", 1)], "rate_date date, currency string, inr_per_unit int")
    inr = inr.withColumn("inr_per_unit", F.col("inr_per_unit").cast("decimal(12,4)"))
    fx = fx.unionByName(inr)
    write_silver(ctx, fx, "fx_rates")
    currencies = []
    # the list of known currencies, used by the order, payment and return rules
    for row in fx.select("currency").distinct().collect():
        currencies.append(row["currency"])
    return currencies


def build_customers(ctx: Ctx, results: dict) -> None:
    """Customer snapshot: one row per customer, with the two CDC hashes."""
    raw = read_day(ctx, "bronze", "customers_raw", "_ingest_date")
    # the columns we expect; any other column is new from the source
    known = ["customer_id", "first_name", "last_name", "email", "phone", "city", "state", "country",
             "loyalty_tier", "signup_date", "marketing_opt_in", "updated_at"]
    columns = [
        F.trim("customer_id").alias("customer_id"),
        F.trim("first_name").alias("first_name"),
        F.trim("last_name").alias("last_name"),
        F.lower(F.trim("email")).alias("email"),            # "  ANANYA.RAO7@EXAMPLE.COM " -> ananya.rao7@example.com
        F.trim("phone").alias("phone"),
        F.trim("city").alias("city"),
        F.trim("state").alias("state"),
        F.trim("country").alias("country"),
        F.trim("loyalty_tier").alias("loyalty_tier"),
        F.to_date("signup_date").alias("signup_date"),
        (F.lower(F.trim("marketing_opt_in")) == "true").alias("marketing_opt_in"),
        ts_col("updated_at").alias("updated_at"),
    ]
    for c in raw.columns:                     # a column the source adds later is carried along as text
        if c not in AUDIT_COLUMNS and c not in known:
            columns.append(F.col(c))
    # text -> clean typed columns
    typed = raw.select(*columns)

    # rule: a customer must have an id
    reason = F.when(F.col("customer_id").isNull(), "missing customer_id")
    # bad rows aside -> newest row per customer -> add the two CDC hashes
    valid = split_bad_rows(ctx, results, "customers", raw, typed, reason)
    kept = keep_latest(valid, ["customer_id"], "updated_at")
    kept = kept.withColumn("record_hash", row_hash("city", "state", "country", "loyalty_tier"))     # SCD Type 2 columns
    kept = kept.withColumn("type1_hash", row_hash("first_name", "last_name", "email", "phone"))   # Type 1 columns
    table = write_silver(ctx, kept, "customers_snapshot", ["customer_id"])

    written = read_day(ctx, "silver", "customers_snapshot")
    # WARN check: emails that do not look like name@domain.tld
    bad_email = written.where(~F.col("email").rlike(r"^[^@\s]+@[^@\s]+\.[a-z]+$")).count()
    results["checks"].append(check("silver", "customers_snapshot", "email format", bad_email, "WARN"))
    count_and_check(ctx, results, "customers", raw.count(), valid.count(), kept.count(), table)


def build_products(ctx: Ctx, results: dict) -> None:
    """Product snapshot: one row per product, with the CDC hash of all its attributes."""
    # today's full product list (text) -> typed columns
    raw = read_day(ctx, "bronze", "products_raw", "_ingest_date")
    typed = raw.select(
        F.trim("product_id").alias("product_id"),
        F.trim("product_name").alias("product_name"),
        F.trim("category").alias("category"),
        F.trim("sub_category").alias("sub_category"),
        F.trim("brand").alias("brand"),
        F.col("unit_price").cast(MONEY).alias("unit_price_inr"),
        F.col("cost_price").cast(MONEY).alias("cost_price_inr"),
        (F.lower(F.trim("is_active")) == "true").alias("is_active"),
        F.to_date("launched_date").alias("launched_date"),
        ts_col("updated_at").alias("updated_at"))
    # rules, checked top to bottom: the first broken rule is the reason
    reason = (F.when(F.col("product_id").isNull(), "missing product_id")
               .when(F.col("unit_price_inr").isNull() | (F.col("unit_price_inr") < 0), "invalid price"))
    valid = split_bad_rows(ctx, results, "products", raw, typed, reason)
    # one row per product (the newest), then the CDC hash of all tracked columns
    kept = keep_latest(valid, ["product_id"], "updated_at")
    kept = kept.withColumn("record_hash", row_hash("product_name", "category", "sub_category", "brand",
                                                   "unit_price_inr", "cost_price_inr", "is_active"))
    table = write_silver(ctx, kept, "products_snapshot")
    count_and_check(ctx, results, "products", raw.count(), valid.count(), kept.count(), table)


def build_coupons_and_inventory(ctx: Ctx, results: dict) -> None:
    """silver.coupons and silver.inventory: reference data, typed; negative stock flagged, not removed."""
    # coupons: reference data, no rules; text -> types
    coupons = read_day(ctx, "bronze", "coupons_raw", "_ingest_date").select(
        F.upper(F.trim("coupon_code")).alias("coupon_code"),
        F.col("discount_pct").cast("int").alias("discount_pct"),
        F.col("min_order_value_inr").cast(MONEY).alias("min_order_value_inr"),
        F.to_date("valid_from").alias("valid_from"),
        F.to_date("valid_to").alias("valid_to"))
    write_silver(ctx, coupons, "coupons")

    # inventory: stock of every product in every warehouse today
    inventory = read_day(ctx, "bronze", "inventory_raw", "_ingest_date").select(
        F.to_date("snapshot_date").alias("snapshot_date"),
        F.trim("product_id").alias("product_id"),
        F.trim("warehouse_id").alias("warehouse_id"),
        F.trim("warehouse_city").alias("warehouse_city"),
        F.trim("region").alias("region"),
        F.col("stock_on_hand").cast("int").alias("stock_on_hand"),
        F.col("reorder_level").cast("int").alias("reorder_level"))
    inventory = inventory.withColumn("is_suspect", F.col("stock_on_hand") < 0)     # a counting error: keep, but flag
    write_silver(ctx, inventory, "inventory")
    # WARN check: count the flagged rows
    negative = read_day(ctx, "silver", "inventory").where("is_suspect").count()
    results["checks"].append(check("silver", "inventory", "no negative stock", negative, "WARN"))


# --------------------------------------------------------------------------
# Orders: rules that look inside the items[] array
# --------------------------------------------------------------------------
def bad_quantity(item: Column) -> Column:
    """True if this order line's quantity is missing, zero or negative."""
    return item["quantity"].isNull() | (item["quantity"] <= 0)


def bad_unit_price(item: Column) -> Column:
    """True if this order line's price is missing or negative."""
    return item["unit_price"].isNull() | (item["unit_price"] < 0)


def no_product(item: Column) -> Column:
    """True if this order line has no product id."""
    return item["product_id"].isNull()


def add_line_amount(total: Column, item: Column) -> Column:
    """Used by F.aggregate to add up an order: total so far + this line's money."""
    return total + item["quantity"] * item["unit_price"] - item["discount"]


def build_orders(ctx: Ctx, results: dict, currencies: list) -> None:
    """silver.orders (one row per order) and silver.order_items (one row per order line)."""
    # today's orders file, all text
    raw = read_day(ctx, "bronze", "orders_raw", "_ingest_date")
    # gift_wrap only exists in files from 2026-12-15: use NULL before that
    if "gift_wrap" in raw.columns:                # the field only exists from 2026-12-15
        gift_wrap = F.col("gift_wrap").cast("boolean")
    else:
        gift_wrap = F.lit(None).cast("boolean")
    typed = raw.select(
        F.trim("order_id").alias("order_id"),
        F.trim("customer_id").alias("customer_id"),
        ts_col("order_ts").alias("order_ts"),
        F.upper(F.trim("currency")).alias("currency"),
        F.lower(F.trim("channel")).alias("channel"),
        F.lower(F.trim("device")).alias("device"),
        F.upper(F.trim("coupon_code")).alias("coupon_code"),
        F.upper(F.trim("status")).alias("status"),
        ts_col("updated_at").alias("updated_at"),
        F.from_json("items", ITEMS_SCHEMA).alias("items"),     # JSON text -> array of structs
        gift_wrap.alias("gift_wrap"))

    # F.exists(items, rule) = true if ANY line of the order breaks the rule
    # an order cannot be from the future (2 days allowed for clock and time-zone errors)
    two_days_ahead = F.date_add(F.lit(ctx.ds).cast("date"), 2)
    reason = (F.when(F.col("order_id").isNull(), "missing order_id")
               .when(F.col("customer_id").isNull(), "missing customer_id")
               .when(F.col("order_ts").isNull(), "invalid order_ts")
               .when(F.to_date("order_ts") > two_days_ahead, "order_ts in the future")
               .when(~F.col("status").isin(ORDER_STATUSES), "unknown status")
               .when(~F.col("currency").isin(currencies), "unknown currency")
               .when(F.col("items").isNull() | (F.size("items") == 0), "no items")
               .when(F.exists("items", bad_quantity), "quantity must be positive")
               .when(F.exists("items", bad_unit_price), "invalid unit_price")
               .when(F.exists("items", no_product), "missing product_id"))
    # bad rows aside
    valid = split_bad_rows(ctx, results, "orders", raw, typed, reason)
    kept = keep_latest(valid.dropDuplicates(), ["order_id"], "updated_at")   # exact copies, then newest version

    # silver.orders: one row per order; order_amount = the sum of its lines
    header = kept.select(
        "order_id", "customer_id", "order_ts", F.to_date("order_ts").alias("order_date"), "currency",
        "channel", "device", "coupon_code", "status", "updated_at", "gift_wrap",
        F.size("items").alias("n_lines"),
        F.aggregate("items", F.lit(0.0).cast("double"), add_line_amount).cast(MONEY).alias("order_amount"))
    table = write_silver(ctx, header, "orders", ["order_date"])

    # explode: one row per element of items[] = one row per order line
    lines = kept.select("order_id", "customer_id", "order_ts", "currency", "channel", "coupon_code", "status",
                        "updated_at", F.explode("items").alias("i"))
    lines = lines.select(
        "order_id",
        F.col("i.line_no").alias("line_no"),
        F.col("i.product_id").alias("product_id"),
        F.col("i.quantity").alias("quantity"),
        F.col("i.unit_price").cast(MONEY).alias("unit_price"),
        F.col("i.discount").cast(MONEY).alias("discount"),
        (F.col("i.quantity") * F.col("i.unit_price") - F.col("i.discount")).cast(MONEY).alias("line_amount"),
        "currency", "customer_id", "order_ts", F.to_date("order_ts").alias("order_date"), "channel",
        "coupon_code", "status", "updated_at")
    # silver.order_items: one row per order line
    write_silver(ctx, lines, "order_items", ["order_date", "product_id"])
    count_and_check(ctx, results, "orders", raw.count(), valid.count(), kept.count(), table)

    # WARN check: order lines whose product is not in today's product file
    products = read_day(ctx, "silver", "products_snapshot").select("product_id")
    today_lines = read_day(ctx, "silver", "order_items")
    unknown = today_lines.join(products, "product_id", "left_anti").count()    # lines with no such product
    results["checks"].append(check("silver", "order_items", "product exists in today's snapshot", unknown, "WARN",
                                   rows_checked=today_lines.count()))


def build_payments(ctx: Ctx, results: dict, currencies: list) -> None:
    """silver.payments: one row per payment attempt or refund (the newest event of each)."""
    # today's payment events (attempts and refunds), all text -> typed
    raw = read_day(ctx, "bronze", "payments_raw", "_ingest_date")
    typed = raw.select(
        F.trim("payment_id").alias("payment_id"),
        F.trim("order_id").alias("order_id"),
        F.col("attempt_no").cast("int").alias("attempt_no"),
        F.upper(F.trim("method")).alias("method"),
        F.col("amount").cast(MONEY).alias("amount"),
        F.upper(F.trim("currency")).alias("currency"),
        F.upper(F.trim("status")).alias("status"),
        F.col("failure_reason"),
        ts_col("event_ts").alias("event_ts"))
    # rules for payments, checked top to bottom
    reason = (F.when(F.col("payment_id").isNull() | F.col("order_id").isNull(), "missing id")
               .when(F.col("amount").isNull() | (F.col("amount") < 0), "invalid amount")
               .when(~F.col("currency").isin(currencies), "unknown currency")
               .when(~F.col("status").isin(PAYMENT_STATUSES), "unknown status"))
    valid = split_bad_rows(ctx, results, "payments", raw, typed, reason)
    # remove exact copies, keep the newest event per payment, add its date
    kept = keep_latest(valid.dropDuplicates(), ["payment_id"], "event_ts")
    kept = kept.withColumn("event_date", F.to_date("event_ts"))
    table = write_silver(ctx, kept, "payments")
    count_and_check(ctx, results, "payments", raw.count(), valid.count(), kept.count(), table)


def build_shipments(ctx: Ctx, results: dict) -> None:
    """One row per shipment for the day, each status's time in its own column (a pivot)."""
    # today's shipment status events (PACKED / SHIPPED / DELIVERED), all text -> typed
    raw = read_day(ctx, "bronze", "shipments_raw", "_ingest_date")
    typed = raw.select(
        F.trim("shipment_id").alias("shipment_id"),
        F.trim("order_id").alias("order_id"),
        F.trim("warehouse_id").alias("warehouse_id"),
        F.trim("carrier").alias("carrier"),
        F.upper(F.trim("status")).alias("status"),
        ts_col("status_ts").alias("status_ts"),
        F.to_date("promised_delivery_date").alias("promised_delivery_date"))
    reason = (F.when(F.col("shipment_id").isNull() | F.col("order_id").isNull(), "missing id")
               .when(~F.col("status").isin(SHIPMENT_STATUSES), "unknown status")
               .when(F.col("status_ts").isNull(), "invalid status_ts"))
    valid = split_bad_rows(ctx, results, "shipments", raw, typed, reason)
    # remove exact copies of an event
    events = valid.dropDuplicates()
    # pivot: a shipment's PACKED, SHIPPED, DELIVERED events -> one row with 3 time columns
    kept = events.groupBy("shipment_id", "order_id", "warehouse_id", "carrier", "promised_delivery_date").agg(
        F.max(F.when(F.col("status") == "PACKED", F.col("status_ts"))).alias("packed_ts"),
        F.max(F.when(F.col("status") == "SHIPPED", F.col("status_ts"))).alias("shipped_ts"),
        F.max(F.when(F.col("status") == "DELIVERED", F.col("status_ts"))).alias("delivered_ts"))
    write_silver(ctx, kept, "shipments")

    # Here events are combined into rows, so R3 counts EVENTS: each filled *_ts column is one event
    bronze_n = raw.count()
    valid_n = valid.count()
    events_n = events.count()
    bad_n = bronze_n - valid_n
    duplicate_n = valid_n - events_n
    filled = (F.col("packed_ts").isNotNull().cast("int") + F.col("shipped_ts").isNotNull().cast("int")
              + F.col("delivered_ts").isNotNull().cast("int"))
    # events written = filled time columns, added up over today's rows
    written_events = read_day(ctx, "silver", "shipments").select(F.sum(filled)).first()[0] or 0
    accounted = written_events + bad_n + duplicate_n
    if bronze_n:
        bad_rate = bad_n / bronze_n
    else:
        bad_rate = 0
    results["recon"].append(recon("R3", "shipments: bronze events = silver events + quarantined + duplicates",
                                  bronze_n, accounted))
    results["checks"].append(check("silver", "shipments", "quarantine rate <= 1%", bad_n, rows_checked=bronze_n,
                                   passed=bad_rate <= 0.01))
    results["checks"].append(check("silver", "shipments", "R3 nothing lost bronze -> silver", abs(bronze_n - accounted),
                                   rows_checked=bronze_n, passed=bronze_n == accounted))
    print(f"silver shipments     bronze {bronze_n:>10,}  events kept {written_events:>8,}  "
          f"quarantined {bad_n:>7,}  duplicates {duplicate_n:>7,}")


def build_returns(ctx: Ctx, results: dict, currencies: list) -> None:
    """silver.returns: one row per returned order line."""
    # today's returns, all text -> typed
    raw = read_day(ctx, "bronze", "returns_raw", "_ingest_date")
    typed = raw.select(
        F.trim("return_id").alias("return_id"),
        F.trim("order_id").alias("order_id"),
        F.col("line_no").cast("int").alias("line_no"),
        F.trim("product_id").alias("product_id"),
        F.col("quantity_returned").cast("int").alias("quantity_returned"),
        F.upper(F.trim("reason")).alias("reason"),
        F.col("refund_amount").cast(MONEY).alias("refund_amount"),
        F.upper(F.trim("currency")).alias("currency"),
        F.upper(F.trim("status")).alias("status"),
        ts_col("return_ts").alias("return_ts"))
    reason = (F.when(F.col("return_id").isNull() | F.col("order_id").isNull(), "missing id")
               .when(F.col("quantity_returned").isNull() | (F.col("quantity_returned") <= 0), "quantity must be positive")
               .when(F.col("refund_amount").isNull() | (F.col("refund_amount") < 0), "invalid refund")
               .when(~F.col("currency").isin(currencies), "unknown currency"))
    valid = split_bad_rows(ctx, results, "returns", raw, typed, reason)
    # remove exact copies, newest version per return, add its date
    kept = keep_latest(valid.dropDuplicates(), ["return_id"], "return_ts")
    kept = kept.withColumn("return_date", F.to_date("return_ts"))
    table = write_silver(ctx, kept, "returns")
    count_and_check(ctx, results, "returns", raw.count(), valid.count(), kept.count(), table)


def build_web_events(ctx: Ctx, results: dict) -> None:
    """silver.web_events: one row per click, bots flagged."""
    # today's clicks, all text -> typed
    raw = read_day(ctx, "bronze", "clickstream_raw", "_ingest_date")
    typed = raw.select(
        F.trim("event_id").alias("event_id"),
        F.trim("visitor_id").alias("visitor_id"),
        F.trim("customer_id").alias("customer_id"),
        F.lower(F.trim("event_type")).alias("event_type"),
        F.col("page_url"),
        F.trim("product_id").alias("product_id"),
        F.trim("order_id").alias("order_id"),
        ts_col("event_ts").alias("event_ts"),
        F.lower(F.trim("device")).alias("device"),
        F.col("user_agent"))
    reason = (F.when(F.col("event_id").isNull() | F.col("visitor_id").isNull(), "missing id")
               .when(F.col("event_ts").isNull(), "invalid event_ts")
               .when(~F.col("event_type").isin(EVENT_TYPES), "unknown event_type"))
    valid = split_bad_rows(ctx, results, "clickstream", raw, typed, reason)
    # one row per event id (the file repeats some clicks)
    kept = keep_latest(valid, ["event_id"], "event_ts")
    # a user agent containing 'bot' (e.g. Googlebot) is not a person: flag it, keep it
    kept = kept.withColumn("is_bot", F.lower(F.col("user_agent")).contains("bot"))
    kept = kept.withColumn("event_date", F.to_date("event_ts"))
    table = write_silver(ctx, kept, "web_events", ["event_date", "visitor_id"])
    count_and_check(ctx, results, "clickstream", raw.count(), valid.count(), kept.count(), table)


def run(ctx: Ctx) -> None:
    """Task 2: build every silver table for today, then save the quarantine, the checks and R3."""
    start(ctx)
    results = {"quarantine": [], "checks": [], "recon": []}    # filled by the build_* functions
    # fx first: orders, payments and returns check their currency against this list
    currencies = build_fx(ctx, results)
    build_customers(ctx, results)
    build_products(ctx, results)
    build_coupons_and_inventory(ctx, results)
    build_orders(ctx, results, currencies)
    build_payments(ctx, results, currencies)
    build_shipments(ctx, results)
    build_returns(ctx, results, currencies)
    build_web_events(ctx, results)

    # all quarantined rows of the day, from every dataset, in one table
    quarantine = results["quarantine"][0]
    for frame in results["quarantine"][1:]:
        quarantine = quarantine.unionByName(frame)
    replace_where(ctx, quarantine, ctx.t("silver", "quarantine"), f"ingest_date = DATE'{ctx.ds}'")

    # save to the ops tables, then stop if a BLOCK check failed
    record_recon(ctx, results["recon"])
    record_checks(ctx, results["checks"])
    stop_if_blocked(results["checks"])
    print(f"build_silver {ctx.ds}: OK")


if __name__ == "__main__":
    run(ctx_from_args())
