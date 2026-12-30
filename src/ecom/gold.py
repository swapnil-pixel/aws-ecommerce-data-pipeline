"""
Task 4: build_gold_facts. Join one day's silver events to the dimensions and write them
into the fact tables.

    late-arriving customer   an order for a customer who is not in dim_customer yet gets
                             a placeholder row (is_inferred = true); task 3 fills it in when
                             the customer arrives in a later file
    point-in-time join       each order line takes the customer_sk of the customer VERSION
                             that was valid at order time (SCD2)
    FX "as of" join          each amount is converted with the rate of its own date; a day
                             with no rate uses the latest earlier rate
    coupon range join        a coupon counts only if the order date is between valid_from and
                             valid_to and the order reaches the minimum value
    upsert                   MERGE by key; an existing row is replaced only by a NEWER version
    shipments                status times that arrive on different days are combined in one row
    sessionization           clicks of one visitor become one session until a 30-minute gap
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from common import Ctx, ctx_from_args, merge, read_day, replace_where, save_state, start
from cdc import DIM_CUSTOMER_COLUMNS, FAR_FUTURE, FAR_PAST, customer_sk

MONEY = "decimal(16,2)"
SESSION_GAP_SECONDS = 30 * 60


def date_key(column) -> F.Column:
    """2026-12-10 -> 20261210 (the key of dim_date)."""
    return F.date_format(column, "yyyyMMdd").cast("int")


def upsert(ctx: Ctx, df: DataFrame, table: str, keys: list, newer: str = None, cluster_by: list = None) -> None:
    """MERGE df into table on `keys`: insert new rows; replace an existing row only if the
    incoming row is newer (its `newer` column is greater)."""
    # build the three parts of the MERGE SQL from the column names:
    # ON t.k1 = s.k1 AND ... / SET t.c = s.c, ... / INSERT (c, ...) VALUES (s.c, ...)
    on_parts = []
    for k in keys:
        on_parts.append(f"t.{k} = s.{k}")
    set_parts = []
    for c in df.columns:
        set_parts.append(f"t.{c} = s.{c}")
    value_parts = []
    for c in df.columns:
        value_parts.append(f"s.{c}")
    # with `newer`, an older version arriving late never overwrites a newer row
    when_matched = "WHEN MATCHED"
    if newer:
        when_matched = f"WHEN MATCHED AND s.{newer} > t.{newer}"
    merge(ctx, df, table, " AND ".join(on_parts),
          f"{when_matched} THEN UPDATE SET {', '.join(set_parts)}",
          f"WHEN NOT MATCHED THEN INSERT ({', '.join(df.columns)}) VALUES ({', '.join(value_parts)})",
          cluster_by)


def fx_calendar(ctx: Ctx, dates: DataFrame) -> DataFrame:
    """One rate per currency per DAY (columns fx_date, currency, fx_rate), for every day
    from the earliest to the latest date we need. A day with no rate takes the latest
    earlier rate (carried forward); days before the first known rate take the first rate."""
    # all rates we have, up to today (never use a rate from the future)
    fx = ctx.spark.table(ctx.t("silver", "fx_rates")).select("rate_date", "currency", "inr_per_unit")
    fx = fx.where(F.col("rate_date") <= F.lit(ctx.ds).cast("date"))

    # the range of days: from the earliest needed date (or first rate) to the latest (or today)
    # work out the first and last day the calendar must cover
    first_rate_day = fx.agg(F.min("rate_date")).first()[0]
    date_column = dates.columns[0]
    lowest, highest = dates.agg(F.min(date_column), F.max(date_column)).first()
    start_day = first_rate_day
    if lowest is not None and (start_day is None or lowest < start_day):
        start_day = lowest
    end_day = ctx.d
    if highest is not None and highest > end_day:
        end_day = highest

    # every (day, currency) pair, with the rate where one exists that day (else NULL)
    days = ctx.spark.sql(f"SELECT explode(sequence(DATE'{start_day}', DATE'{end_day}')) AS day")
    grid = days.crossJoin(fx.select("currency").distinct())
    grid = grid.join(fx.withColumnRenamed("rate_date", "day"), ["day", "currency"], "left")

    # fill the NULLs: last known rate up to this day; if none yet, the first rate after it
    up_to_today = Window.partitionBy("currency").orderBy("day").rowsBetween(Window.unboundedPreceding, 0)
    from_today = Window.partitionBy("currency").orderBy("day").rowsBetween(0, Window.unboundedFollowing)
    last_known = F.last("inr_per_unit", ignorenulls=True).over(up_to_today)
    next_known = F.first("inr_per_unit", ignorenulls=True).over(from_today)
    grid = grid.withColumn("rate", F.coalesce(last_known, next_known))
    return grid.select(F.col("day").alias("fx_date"), "currency", F.col("rate").alias("fx_rate"))


def add_inferred_customers(ctx: Ctx, lines: DataFrame) -> int:
    """Customers on today's orders who are not in dim_customer yet get a placeholder row."""
    dim_table = ctx.t("gold", "dim_customer")
    # customers on today's orders that dim_customer does not have (left_anti = no match)
    known = ctx.spark.table(dim_table).select("customer_id").distinct()
    missing = lines.select("customer_id").distinct().join(known, "customer_id", "left_anti")
    n = missing.count()
    # one placeholder row per missing customer: city etc. "Unknown", is_inferred = true, version 1
    if n:
        rows = missing.withColumn("effective_from", F.to_timestamp(F.lit(FAR_PAST)))
        rows = rows.withColumn("customer_sk", customer_sk("customer_id", "effective_from"))
        rows = rows.select(
            "customer_sk",
            "customer_id",
            F.lit(None).cast("string").alias("first_name"),
            F.lit(None).cast("string").alias("last_name"),
            F.lit(None).cast("string").alias("email"),
            F.lit(None).cast("string").alias("phone"),
            F.lit(None).cast("boolean").alias("marketing_opt_in"),
            F.lit("Unknown").alias("city"),
            F.lit("Unknown").alias("state"),
            F.lit("Unknown").alias("country"),
            F.lit("Unknown").alias("loyalty_tier"),
            F.lit(None).cast("date").alias("signup_date"),
            "effective_from",
            F.to_timestamp(F.lit(FAR_FUTURE)).alias("effective_to"),
            F.lit(True).alias("is_current"),
            F.lit(False).alias("is_deleted"),
            F.lit(None).cast("timestamp").alias("deleted_at"),
            F.lit(None).cast("string").alias("record_hash"),
            F.lit(None).cast("string").alias("type1_hash"),
            F.lit(1).alias("version"),
            F.lit(True).alias("is_inferred"),
            F.current_timestamp().alias("loaded_at"))
        # add the placeholders to dim_customer
        rows.select(*DIM_CUSTOMER_COLUMNS).write.format("delta").mode("append").saveAsTable(dim_table)
    print(f"inferred customers added: {n}")
    return n


def build_order_items(ctx: Ctx) -> list:
    """fact_order_item: one row per order line, in INR, with the customer version, cost,
    coupon and margin. Returns the order dates this delivery touched."""
    # today's order lines from silver
    lines = read_day(ctx, "silver", "order_items")
    inferred = add_inferred_customers(ctx, lines)
    # the 4 tables we join to: customer versions, product cost, coupons, FX calendar
    customers = ctx.spark.table(ctx.t("gold", "dim_customer")).select(
        F.col("customer_id").alias("c_id"), "customer_sk", "effective_from", "effective_to")
    products = ctx.spark.table(ctx.t("gold", "dim_product")).select("product_id", "cost_price_inr")
    coupons = ctx.spark.table(ctx.t("gold", "dim_coupon")).select(
        "coupon_code", "discount_pct", "min_order_value_inr", "valid_from", "valid_to")
    fx = F.broadcast(fx_calendar(ctx, lines.select("order_date")))      # small table: send it to every worker

    # point in time: the customer version whose validity period contains the order time
    same_customer = lines["customer_id"] == customers["c_id"]
    valid_at_order_time = (lines["order_ts"] >= customers["effective_from"]) & (lines["order_ts"] < customers["effective_to"])
    j = lines.join(customers, same_customer & valid_at_order_time, "left")
    # product cost (left join: a line with an unknown product is kept)
    j = j.join(products, "product_id", "left")
    # the rate of the order's currency on the order's date
    j = j.join(fx, (lines["currency"] == fx["currency"]) & (lines["order_date"] == fx["fx_date"]), "left")
    j = j.drop(fx["currency"])
    # money in INR = money in the order currency x rate
    j = j.withColumn("line_amount_inr", (F.col("line_amount") * F.col("fx_rate")).cast(MONEY))

    # coupon: valid on the order date (range join) and the whole order reaches the minimum
    j = j.join(F.broadcast(coupons), "coupon_code", "left")
    # order total = sum of all lines of the same order (a window keeps one row per line)
    j = j.withColumn("order_amount_inr", F.sum("line_amount_inr").over(Window.partitionBy("order_id")))
    j = j.withColumn("coupon_valid", F.col("coupon_code").isNotNull()
                     & F.col("order_date").between(F.col("valid_from"), F.col("valid_to"))
                     & (F.col("order_amount_inr") >= F.col("min_order_value_inr")))
    # the coupon's % off each line; 0 if the coupon is not valid
    discount = F.when(F.col("coupon_valid"), F.col("line_amount_inr") * F.col("discount_pct") / 100).otherwise(0)
    j = j.withColumn("coupon_discount_inr", discount.cast(MONEY))
    j = j.withColumn("net_amount_inr", (F.col("line_amount_inr") - F.col("coupon_discount_inr")).cast(MONEY))
    # cost and margin (profit) of the line
    j = j.withColumn("cost_inr", (F.col("cost_price_inr") * F.col("quantity")).cast(MONEY))
    j = j.withColumn("margin_inr", (F.col("net_amount_inr") - F.col("cost_inr")).cast(MONEY))

    fact = j.select(
        # the final columns of fact_order_item, in order
        "order_id", "line_no", "customer_id", "customer_sk", "product_id",
        date_key("order_date").alias("date_key"), "order_date", "order_ts", "channel", "currency",
        "quantity", "unit_price", "discount", "line_amount",
        F.col("fx_rate").cast("decimal(12,4)").alias("fx_rate"), "line_amount_inr", "coupon_code",
        F.coalesce("coupon_valid", F.lit(False)).alias("coupon_valid"), "coupon_discount_inr",
        "net_amount_inr", "cost_inr", "margin_inr", "status", "updated_at",
        F.lit(ctx.ds).cast("date").alias("ingest_date"))
    # insert new lines; replace a line only with a newer version (updated_at)
    upsert(ctx, fact, ctx.t("gold", "fact_order_item"), ["order_id", "line_no"], newer="updated_at",
           cluster_by=["order_date", "product_id"])

    # the order dates of today's lines: task 5 rebuilds the marts for exactly these dates
    touched = []
    for row in lines.select("order_date").distinct().collect():
        touched.append(row[0].isoformat())
    touched = sorted(touched)
    save_state(ctx, "touched_order_dates", touched)       # task 5 rebuilds these dates
    save_state(ctx, "inferred_customers", inferred)
    return touched


def build_payments(ctx: Ctx) -> None:
    """fact_payment: today's payment events converted to INR, MERGEd by payment_id (newer event wins)."""
    # today's payment events + the rate of their currency on their date
    pay = read_day(ctx, "silver", "payments")
    fx = F.broadcast(fx_calendar(ctx, pay.select("event_date")))
    j = pay.join(fx, (pay["currency"] == fx["currency"]) & (pay["event_date"] == fx["fx_date"]), "left")
    j = j.drop(fx["currency"])
    fact = j.select(
        "payment_id", "order_id", "attempt_no", "method", "amount", "currency",
        (F.col("amount") * F.col("fx_rate")).cast(MONEY).alias("amount_inr"), "status", "failure_reason",
        "event_ts", "event_date", date_key("event_date").alias("date_key"),
        F.lit(ctx.ds).cast("date").alias("ingest_date"))
    upsert(ctx, fact, ctx.t("gold", "fact_payment"), ["payment_id"], newer="event_ts")


def build_shipments(ctx: Ctx) -> None:
    """One row per shipment. A time that is already known is never overwritten with NULL:
    coalesce(new value, old value)."""
    s = read_day(ctx, "silver", "shipments").drop("ingest_date")
    table = ctx.t("gold", "fact_shipment")
    if not ctx.exists(table):
        # first run: create the table, with the delivery date and on-time flag
        first = s.withColumn("delivered_date", F.to_date("delivered_ts"))
        first = first.withColumn("on_time", F.col("delivered_date") <= F.col("promised_delivery_date"))
        first = first.withColumn("last_ingest_date", F.lit(ctx.ds).cast("date"))
        first.write.format("delta").saveAsTable(table)
        return
    # later runs: fill in the times that arrived today, keep the ones already known
    merge(ctx, s, table, "t.shipment_id = s.shipment_id",
          "WHEN MATCHED THEN UPDATE SET "
          "t.packed_ts = coalesce(s.packed_ts, t.packed_ts), "
          "t.shipped_ts = coalesce(s.shipped_ts, t.shipped_ts), "
          "t.delivered_ts = coalesce(s.delivered_ts, t.delivered_ts), "
          "t.delivered_date = to_date(coalesce(s.delivered_ts, t.delivered_ts)), "
          "t.on_time = to_date(coalesce(s.delivered_ts, t.delivered_ts)) <= t.promised_delivery_date, "
          f"t.last_ingest_date = DATE'{ctx.ds}'",
          "WHEN NOT MATCHED THEN INSERT (shipment_id, order_id, warehouse_id, carrier, promised_delivery_date, "
          "packed_ts, shipped_ts, delivered_ts, delivered_date, on_time, last_ingest_date) "
          "VALUES (s.shipment_id, s.order_id, s.warehouse_id, s.carrier, s.promised_delivery_date, "
          "s.packed_ts, s.shipped_ts, s.delivered_ts, to_date(s.delivered_ts), "
          f"to_date(s.delivered_ts) <= s.promised_delivery_date, DATE'{ctx.ds}')")


def build_returns(ctx: Ctx) -> None:
    """fact_return: today's returns, refund converted to INR, MERGEd by return_id (newer wins)."""
    # today's returns + the rate of their currency on the return date
    r = read_day(ctx, "silver", "returns")
    fx = F.broadcast(fx_calendar(ctx, r.select("return_date")))
    j = r.join(fx, (r["currency"] == fx["currency"]) & (r["return_date"] == fx["fx_date"]), "left")
    j = j.drop(fx["currency"])
    fact = j.select(
        "return_id", "order_id", "line_no", "product_id", "quantity_returned", "reason", "refund_amount",
        "currency", (F.col("refund_amount") * F.col("fx_rate")).cast(MONEY).alias("refund_inr"),
        "return_ts", "return_date", date_key("return_date").alias("date_key"),
        F.lit(ctx.ds).cast("date").alias("ingest_date"))
    upsert(ctx, fact, ctx.t("gold", "fact_return"), ["return_id"], newer="return_ts")


def build_sessions(ctx: Ctx) -> None:
    """Clicks -> sessions. A visitor's clicks are sorted by time; a click more than 30 minutes
    after the previous one starts a new session."""
    # today's clicks
    events = read_day(ctx, "silver", "web_events")
    # each visitor's clicks in time order; lag() = the previous click's time
    by_visitor = Window.partitionBy("visitor_id").orderBy("event_ts", "event_id")
    seconds_since_previous = F.col("event_ts").cast("long") - F.lag("event_ts").over(by_visitor).cast("long")
    starts_session = seconds_since_previous.isNull() | (seconds_since_previous > SESSION_GAP_SECONDS)
    events = events.withColumn("new_session", F.when(starts_session, 1).otherwise(0))
    # running total of new_session = the session number of each click (1, 1, 1, 2, 2, ...)
    running = by_visitor.rowsBetween(Window.unboundedPreceding, 0)
    events = events.withColumn("session_no", F.sum("new_session").over(running))

    # one row per (visitor, session): when, how many clicks, how far down the funnel
    sessions = events.groupBy("visitor_id", "session_no").agg(
        F.min("event_ts").alias("session_start"),
        F.max("event_ts").alias("session_end"),
        F.max("customer_id").alias("customer_id"),
        F.first("device", ignorenulls=True).alias("device"),
        F.max(F.col("is_bot").cast("int")).cast("boolean").alias("is_bot"),
        F.count("*").alias("events"),
        F.sum((F.col("event_type") == "page_view").cast("int")).alias("page_views"),
        F.max((F.col("event_type") == "add_to_cart").cast("int")).cast("boolean").alias("reached_cart"),
        F.max((F.col("event_type") == "checkout_start").cast("int")).cast("boolean").alias("reached_checkout"),
        F.max((F.col("event_type") == "purchase").cast("int")).cast("boolean").alias("purchased"),
        F.max("order_id").alias("order_id"))
    fact = sessions.select(
        # session_id = visitor id + start time, e.g. V000000042-20261210184650
        F.concat_ws("-", "visitor_id", F.date_format("session_start", "yyyyMMddHHmmss")).alias("session_id"),
        "visitor_id", "customer_id", "device", "is_bot", "session_start", "session_end",
        (F.col("session_end").cast("long") - F.col("session_start").cast("long")).alias("duration_sec"),
        "events", "page_views", "reached_cart", "reached_checkout", "purchased", "order_id",
        F.to_date("session_start").alias("session_date"),
        date_key(F.to_date("session_start")).alias("date_key"),
        F.lit(ctx.ds).cast("date").alias("ingest_date"))
    # replace today's sessions (a re-run does not add them twice)
    replace_where(ctx, fact, ctx.t("gold", "fact_web_session"), f"ingest_date = DATE'{ctx.ds}'", ["session_date"])


def build_inventory(ctx: Ctx) -> None:
    """fact_inventory_daily: today's stock per product and warehouse, with stock-out flags."""
    inv = read_day(ctx, "silver", "inventory").select(
        "snapshot_date", date_key("snapshot_date").alias("date_key"), "product_id", "warehouse_id",
        "stock_on_hand", "reorder_level",
        (F.col("stock_on_hand") <= 0).alias("stock_out"),
        (F.col("stock_on_hand") < F.col("reorder_level")).alias("below_reorder"),
        "is_suspect")
    replace_where(ctx, inv, ctx.t("gold", "fact_inventory_daily"), f"snapshot_date = DATE'{ctx.ds}'")


def run(ctx: Ctx) -> None:
    """Task 4: build all 6 fact tables for today."""
    start(ctx)
    touched = build_order_items(ctx)
    build_payments(ctx)
    build_shipments(ctx)
    build_returns(ctx)
    build_sessions(ctx)
    build_inventory(ctx)
    print(f"build_gold_facts {ctx.ds}: OK (order dates touched: {', '.join(touched)})")


if __name__ == "__main__":
    run(ctx_from_args())
