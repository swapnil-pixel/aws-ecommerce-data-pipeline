"""
Task 5: build_marts. Business-ready tables for the dashboard.

    mart_daily_sales       order_date x category x channel: orders, units, gross, coupons,
                           net, returns, net after returns, margin (INR)
    mart_customer_360      one row per customer: first/last order, orders, net spend,
                           RFM scores and segment, cohort month (no personal data)
    mart_funnel_daily      session_date x device: sessions -> cart -> checkout -> purchase
    mart_delivery_sla      delivered_date x warehouse x carrier: on-time %
    mart_inventory_health  snapshot_date x product x warehouse: stock-outs, days of cover

Late orders, status updates and returns change EARLIER dates, so each mart rebuilds every
date that today's delivery touched (replaceWhere on those dates), not only today.
"""

from pyspark.sql import Window
from pyspark.sql import functions as F

from common import Ctx, ctx_from_args, load_state, overwrite, replace_where, save_state, start

MONEY = "decimal(18,2)"


def in_dates(column: str, dates: list) -> str:
    """SQL condition: column IN (DATE'2026-12-10', DATE'2026-12-11', ...)."""
    if not dates:
        return "1 = 0"                     # no dates: match nothing
    literals = []
    for d in dates:
        literals.append("DATE'" + d + "'")
    return f"{column} IN ({', '.join(literals)})"


def distinct_dates(df, column: str) -> list:
    """The distinct dates in a column, as 'YYYY-MM-DD' text."""
    dates = []
    for row in df.select(column).distinct().collect():
        dates.append(row[0].isoformat())
    return dates


def daily_sales(ctx: Ctx, touched: list) -> list:
    """mart_daily_sales: sales per order_date x category x channel, rebuilt for every date
    today's delivery touched. Returns those dates."""
    items = ctx.spark.table(ctx.t("gold", "fact_order_item"))
    returns = ctx.spark.table(ctx.t("gold", "fact_return"))
    products = ctx.spark.table(ctx.t("gold", "dim_product")).select("product_id", "category")

    # dates to rebuild: dates of today's order lines + order dates of today's returns
    today_returns = returns.where(F.col("ingest_date") == F.lit(ctx.ds).cast("date"))
    return_dates = distinct_dates(today_returns.join(items, ["order_id", "line_no"]), "order_date")
    dates = sorted(set(touched) | set(return_dates))

    # the order lines of those dates, not cancelled, with their product category
    sold = items.where(in_dates("order_date", dates)).where(F.col("status") != "CANCELLED")
    sold = sold.join(products, "product_id", "left").fillna({"category": "Unknown"})
    # add up per date, category and channel
    totals = sold.groupBy("order_date", "category", "channel").agg(
        F.countDistinct("order_id").alias("orders"),
        F.sum("quantity").alias("units"),
        F.sum("line_amount_inr").cast(MONEY).alias("gross_inr"),
        F.sum("coupon_discount_inr").cast(MONEY).alias("coupon_discount_inr"),
        F.sum("net_amount_inr").cast(MONEY).alias("net_inr"),
        F.sum("margin_inr").cast(MONEY).alias("margin_inr"))

    # refunds, counted on the date of the ORIGINAL order
    refunds = returns.select("order_id", "line_no", "product_id", "refund_inr")
    refunds = refunds.join(items.select("order_id", "line_no", "order_date", "channel"), ["order_id", "line_no"])
    refunds = refunds.where(in_dates("order_date", dates)).join(products, "product_id", "left")
    refunds = refunds.groupBy("order_date", F.coalesce("category", F.lit("Unknown")).alias("category"), "channel") \
                     .agg(F.sum("refund_inr").alias("returns_inr"))

    # put sales and refunds side by side; no refund = 0
    mart = totals.join(refunds, ["order_date", "category", "channel"], "left")
    mart = mart.withColumn("returns_inr", F.coalesce("returns_inr", F.lit(0)).cast(MONEY))
    mart = mart.withColumn("net_after_returns_inr", (F.col("net_inr") - F.col("returns_inr")).cast(MONEY))
    mart = mart.withColumn("avg_order_value_inr", F.try_divide(F.col("net_inr"), F.col("orders")).cast(MONEY))
    mart = mart.withColumn("date_key", F.date_format("order_date", "yyyyMMdd").cast("int"))
    # replace exactly those dates in the mart
    replace_where(ctx, mart, ctx.t("gold", "mart_daily_sales"), in_dates("order_date", dates), ["order_date"])
    return dates


def customer_360(ctx: Ctx) -> None:
    """One row per customer who has ordered. RFM = Recency, Frequency, Monetary, each scored
    1 (low) to 5 (high) by NTILE(5): customers are sorted and cut into 5 equal groups."""
    # all order lines (not cancelled) and all refunds, per customer
    items = ctx.spark.table(ctx.t("gold", "fact_order_item")).where(F.col("status") != "CANCELLED")
    refunds = ctx.spark.table(ctx.t("gold", "fact_return"))
    refunds = refunds.join(items.select("order_id", "line_no", "customer_id"), ["order_id", "line_no"])
    refunds = refunds.groupBy("customer_id").agg(F.sum("refund_inr").alias("refunds_inr"))

    # one row per customer: first and last order, number of orders, money spent
    per_customer = items.groupBy("customer_id").agg(
        F.min("order_date").alias("first_order_date"),
        F.max("order_date").alias("last_order_date"),
        F.countDistinct("order_id").alias("orders"),
        F.sum("net_amount_inr").alias("spend_inr"))
    per_customer = per_customer.join(refunds, "customer_id", "left")
    per_customer = per_customer.withColumn(
        "net_spend_inr", (F.col("spend_inr") - F.coalesce("refunds_inr", F.lit(0))).cast(MONEY))
    per_customer = per_customer.withColumn(
        "recency_days", F.datediff(F.lit(ctx.ds).cast("date"), "last_order_date"))

    # NTILE(5) over the sorted customers gives 1 (lowest fifth) to 5 (highest fifth)
    rfm = per_customer.withColumn("r_score", F.ntile(5).over(Window.orderBy(F.col("recency_days").desc())))
    rfm = rfm.withColumn("f_score", F.ntile(5).over(Window.orderBy("orders")))
    rfm = rfm.withColumn("m_score", F.ntile(5).over(Window.orderBy("net_spend_inr")))
    days_since_first = F.datediff(F.lit(ctx.ds).cast("date"), "first_order_date")
    # a simple segment from the scores (the first rule that fits wins)
    rfm = rfm.withColumn("segment",
                         F.when((F.col("r_score") >= 4) & (F.col("f_score") >= 4), "Champions")
                          .when(days_since_first <= 7, "New")
                          .when(F.col("f_score") >= 4, "Loyal")
                          .when((F.col("r_score") <= 2) & (F.col("f_score") >= 3), "At risk")
                          .otherwise("Regular"))
    rfm = rfm.withColumn("cohort_month", F.date_format("first_order_date", "yyyy-MM"))

    # city and tier from the customer's CURRENT version (no names, emails or phones)
    current = ctx.spark.table(ctx.t("gold", "dim_customer")).where("is_current").select(
        "customer_id", "city", "state", "loyalty_tier", "is_deleted", "is_inferred")
    mart = rfm.join(current, "customer_id", "left").drop("spend_inr", "refunds_inr")
    mart = mart.withColumn("as_of_date", F.lit(ctx.ds).cast("date"))
    overwrite(ctx, mart, ctx.t("gold", "mart_customer_360"))


def funnel(ctx: Ctx) -> None:
    """mart_funnel_daily: per day and device, how many visits reached cart, checkout, purchase."""
    sessions = ctx.spark.table(ctx.t("gold", "fact_web_session"))
    dates = distinct_dates(sessions.where(F.col("ingest_date") == F.lit(ctx.ds).cast("date")), "session_date")
    # the session dates in today's delivery; bots are left out
    humans = sessions.where(in_dates("session_date", dates)).where(~F.col("is_bot"))
    mart = humans.groupBy("session_date", "device").agg(
        F.count("*").alias("sessions"),
        F.sum(F.col("reached_cart").cast("int")).alias("cart_sessions"),
        F.sum(F.col("reached_checkout").cast("int")).alias("checkout_sessions"),
        F.sum(F.col("purchased").cast("int")).alias("purchase_sessions"))
    # try_divide returns NULL instead of failing when dividing by 0
    mart = mart.withColumn("cart_rate", F.round(F.try_divide(F.col("cart_sessions"), F.col("sessions")), 4))
    mart = mart.withColumn("checkout_rate", F.round(F.try_divide(F.col("checkout_sessions"), F.col("cart_sessions")), 4))
    mart = mart.withColumn("purchase_rate", F.round(F.try_divide(F.col("purchase_sessions"), F.col("checkout_sessions")), 4))
    mart = mart.withColumn("conversion_rate", F.round(F.try_divide(F.col("purchase_sessions"), F.col("sessions")), 4))
    replace_where(ctx, mart, ctx.t("gold", "mart_funnel_daily"), in_dates("session_date", dates))


def delivery_sla(ctx: Ctx) -> None:
    """mart_delivery_sla: per delivery day, warehouse and carrier, the share delivered on time."""
    ship = ctx.spark.table(ctx.t("gold", "fact_shipment"))
    # shipments updated today that have a delivery date: rebuild those delivery dates
    delivered_today = ship.where(F.col("last_ingest_date") == F.lit(ctx.ds).cast("date"))
    delivered_today = delivered_today.where(F.col("delivered_date").isNotNull())
    dates = distinct_dates(delivered_today, "delivered_date")
    mart = ship.where(in_dates("delivered_date", dates)).groupBy("delivered_date", "warehouse_id", "carrier").agg(
        F.count("*").alias("delivered"),
        F.sum(F.col("on_time").cast("int")).alias("on_time"))
    mart = mart.withColumn("on_time_pct", F.round(100 * F.try_divide(F.col("on_time"), F.col("delivered")), 1))
    replace_where(ctx, mart, ctx.t("gold", "mart_delivery_sla"), in_dates("delivered_date", dates))


def inventory_health(ctx: Ctx) -> None:
    """Days of cover = stock / average daily units sold (last 7 days, split over the warehouses)."""
    today = F.lit(ctx.ds).cast("date")
    inv = ctx.spark.table(ctx.t("gold", "fact_inventory_daily")).where(F.col("snapshot_date") == today)
    demand = ctx.spark.table(ctx.t("gold", "fact_order_item"))
    # units sold per product over the last 7 days, divided by 7 = average per day
    demand = demand.where(F.col("order_date").between(F.date_sub(today, 6), today))
    demand = demand.where(F.col("status") != "CANCELLED")
    demand = demand.groupBy("product_id").agg((F.sum("quantity") / 7).alias("avg_daily_units"))
    # spread that over the warehouses (or 1, so we never divide by 0)
    warehouses = ctx.spark.table(ctx.t("gold", "dim_warehouse")).count() or 1

    mart = inv.join(demand, "product_id", "left")
    mart = mart.withColumn("avg_daily_units_per_warehouse", F.coalesce(F.col("avg_daily_units"), F.lit(0)) / warehouses)
    # days of cover = stock / average daily sales (negative stock counts as 0)
    cover = F.round(F.try_divide(F.greatest(F.col("stock_on_hand"), F.lit(0)), F.col("avg_daily_units_per_warehouse")), 1)
    mart = mart.withColumn("days_of_cover", F.when(F.col("avg_daily_units_per_warehouse") > 0, cover))
    mart = mart.select("snapshot_date", "product_id", "warehouse_id", "stock_on_hand", "stock_out", "below_reorder",
                       "is_suspect", F.round("avg_daily_units_per_warehouse", 2).alias("avg_daily_units"),
                       "days_of_cover")
    replace_where(ctx, mart, ctx.t("gold", "mart_inventory_health"), f"snapshot_date = DATE'{ctx.ds}'")


def run(ctx: Ctx) -> None:
    """Task 5: rebuild the 5 marts for the dates today's delivery touched."""
    start(ctx)
    # the order dates task 4 saved (or just today if there are none)
    touched = load_state(ctx, "touched_order_dates") or [ctx.ds]
    dates = daily_sales(ctx, touched)
    save_state(ctx, "mart_sales_dates", dates)          # task 6 checks these dates (R7)
    customer_360(ctx)
    funnel(ctx)
    delivery_sla(ctx)
    inventory_health(ctx)
    print(f"build_marts {ctx.ds}: OK (sales dates rebuilt: {', '.join(dates)})")


if __name__ == "__main__":
    run(ctx_from_args())
