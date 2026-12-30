"""
Task 6: dq_and_reconcile. Check gold, reconcile it with silver, record the run, and undo
the run if a blocking check fails.

Gold checks (BLOCK unless marked WARN):
    unique keys in every fact and dimension
    SCD2: at most one current row per customer; versions do not overlap or leave gaps
    every order line of the day has a customer version and a date in dim_date
    every order line has a known product                         WARN
    every order line has an FX rate; no negative net amounts
    R4  every order line of the day is in fact_order_item
    R5  money of the day's order lines is the same in silver and gold (local currency)
    R7  mart_daily_sales net = facts net for every rebuilt date
    WARN: today's new orders within +/-40% of the 7-day average
    WARN: captured payment per order = order amount

Write-audit-publish: if any BLOCK check fails, every gold table is restored to the
version saved by task 3 before the run (tables created by this run are dropped), so the
dashboard keeps yesterday's correct numbers. Then the task fails.
"""

import json
from datetime import datetime

from pyspark.sql import Window
from pyspark.sql import functions as F

from cdc import restore_gold
from common import (BlockingCheckFailed, Ctx, append, check, ctx_from_args, failed_blocks, load_state, read_day,
                    recon, record_checks, record_recon, start)
from marts import in_dates


def count_duplicate_keys(ctx: Ctx, table: str, keys: list) -> int:
    """How many key values appear more than once."""
    t = ctx.spark.table(ctx.t("gold", table))
    return t.groupBy(*keys).count().where("count > 1").count()


def gold_checks(ctx: Ctx) -> list:
    """The BLOCK and WARN checks on the gold tables. Returns a list of check results."""
    results = []

    # 1. keys are unique
    # table -> the column(s) that must be unique
    key_columns = [("dim_customer", ["customer_sk"]), ("dim_product", ["product_id"]),
                   ("fact_order_item", ["order_id", "line_no"]), ("fact_payment", ["payment_id"]),
                   ("fact_shipment", ["shipment_id"]), ("fact_return", ["return_id"]),
                   ("fact_web_session", ["session_id"])]
    for table, keys in key_columns:
        duplicates = count_duplicate_keys(ctx, table, keys)
        results.append(check("gold", table, "unique key " + "+".join(keys), duplicates))

    # 2. SCD2 history is consistent
    dim = ctx.spark.table(ctx.t("gold", "dim_customer"))
    # customers with more than one current row
    two_current = dim.where("is_current").groupBy("customer_id").count().where("count > 1").count()
    results.append(check("gold", "dim_customer", "one current row per customer", two_current))
    # each version must end exactly where the next one starts (no gap, no overlap)
    by_customer = Window.partitionBy("customer_id").orderBy("effective_from")
    # lead() = the next version's start; it must equal this version's end
    with_next = dim.withColumn("next_from", F.lead("effective_from").over(by_customer))
    broken = with_next.where(F.col("next_from").isNotNull() & (F.col("effective_to") != F.col("next_from"))).count()
    results.append(check("gold", "dim_customer", "SCD2 versions do not overlap or leave gaps", broken))

    # 3. today's order lines are complete
    # today's order lines in gold
    items = read_day(ctx, "gold", "fact_order_item")
    n_items = items.count()
    # the point-in-time join found no customer version
    no_customer = items.where(F.col("customer_sk").isNull()).count()
    results.append(check("gold", "fact_order_item", "order lines have a customer version", no_customer,
                         rows_checked=n_items))
    products = ctx.spark.table(ctx.t("gold", "dim_product"))
    # product not in dim_product (left_anti keeps rows with no match)
    unknown_product = items.join(products, "product_id", "left_anti").count()
    results.append(check("gold", "fact_order_item", "order lines have a known product", unknown_product, "WARN",
                         rows_checked=n_items))
    dates = ctx.spark.table(ctx.t("gold", "dim_date")).select("date_key")
    # date_key not in dim_date
    unknown_date = items.join(dates, "date_key", "left_anti").count()
    results.append(check("gold", "fact_order_item", "order lines have a date in dim_date", unknown_date,
                         rows_checked=n_items))
    # no FX rate found
    no_rate = items.where(F.col("fx_rate").isNull()).count()
    results.append(check("gold", "fact_order_item", "every order line has an FX rate", no_rate, rows_checked=n_items))
    # coupon bigger than the line amount
    negative = items.where(F.col("net_amount_inr") < 0).count()
    results.append(check("gold", "fact_order_item", "no negative net amounts", negative, rows_checked=n_items))
    return results


def reconciliations(ctx: Ctx, checks: list) -> list:
    """R4, R5, R7: the same numbers seen from two layers must agree."""
    silver = read_day(ctx, "silver", "order_items")
    fact = ctx.spark.table(ctx.t("gold", "fact_order_item"))

    # R4: every silver order line of the day is in gold
    # R4: count today's silver order lines, and how many of them exist in gold
    n_silver = silver.count()
    found = silver.join(fact.select("order_id", "line_no"), ["order_id", "line_no"]).count()

    # R5: same money. Compare only where gold holds this version or a newer one.
    same_version = silver.alias("s").join(fact.alias("f"), ["order_id", "line_no"])
    same_version = same_version.where(F.col("f.updated_at") >= F.col("s.updated_at"))
    silver_amount = float(silver.agg(F.sum("line_amount")).first()[0] or 0)
    gold_amount = float(same_version.agg(F.sum("f.line_amount")).first()[0] or 0)

    results = [
        # the reconciliation rows (saved to ops.reconciliation)
        recon("R4", "order lines of the day present in fact_order_item", n_silver, found),
        recon("R5", "order line amounts (local currency): silver = gold", silver_amount, gold_amount, 0.01),
    ]
    checks.append(check("gold", "fact_order_item", "R4 order lines reached gold", n_silver - found,
                        rows_checked=n_silver))
    r5_ok = abs(silver_amount - gold_amount) <= 0.01
    checks.append(check("gold", "fact_order_item", "R5 money silver = gold", 0 if r5_ok else 1))

    # R7: the mart's net sales = the facts' net sales, for every date the mart rebuilt
    # the dates task 5 rebuilt
    dates = load_state(ctx, "mart_sales_dates") or []
    if dates:
        mart = ctx.spark.table(ctx.t("gold", "mart_daily_sales")).where(in_dates("order_date", dates))
        mart_net = float(mart.agg(F.sum("net_inr")).first()[0] or 0)
        sold = fact.where(in_dates("order_date", dates)).where(F.col("status") != "CANCELLED")
        fact_net = float(sold.agg(F.sum("net_amount_inr")).first()[0] or 0)
        results.append(recon("R7", "mart_daily_sales net = facts net for rebuilt dates", fact_net, mart_net, 1.0))
        r7_ok = abs(mart_net - fact_net) <= 1.0
        checks.append(check("gold", "mart_daily_sales", "R7 mart = facts", 0 if r7_ok else 1))
    return results


def warnings(ctx: Ctx) -> list:
    """Checks that only warn: unusual order volume, payment amount different from the order."""
    results = []
    # new orders today vs the average of the previous 7 days
    placed = ctx.spark.table(ctx.t("silver", "orders")).where(F.col("status") == "PLACED")
    per_day = {}
    for row in placed.groupBy("ingest_date").count().collect():
        per_day[row["ingest_date"].isoformat()] = row["count"]
    # today's count, and the counts of earlier days
    today = per_day.pop(ctx.ds, 0)
    previous = []
    for day in sorted(per_day):              # oldest first, so [-7:] = the 7 most recent days
        if day < ctx.ds:
            previous.append(per_day[day])
    previous = previous[-7:]
    if previous:
        average = sum(previous) / len(previous)
        ok = abs(today - average) <= 0.4 * average
        results.append(check("gold", "silver.orders", "new orders within 40% of 7-day average", 0 if ok else 1,
                             "WARN", today, detail=f"today {today}, average {average:.0f}"))

    # money captured for an order = the order amount
    # money captured per order today vs the order amount (more than 1 apart = mismatch)
    paid = read_day(ctx, "silver", "payments").where(F.col("status") == "CAPTURED")
    paid = paid.groupBy("order_id").agg(F.sum("amount").alias("paid"))
    amounts = ctx.spark.table(ctx.t("silver", "orders")).select("order_id", "order_amount")
    mismatch = paid.join(amounts, "order_id").where(F.abs(F.col("paid") - F.col("order_amount")) > 1).count()
    results.append(check("gold", "fact_payment", "captured payment = order amount", mismatch, "WARN"))
    return results


def run(ctx: Ctx) -> None:
    """Task 6: run all checks, save them, restore gold if a BLOCK check failed, log the run."""
    start(ctx)
    # 1. run every check and reconciliation, and save the results
    checks = gold_checks(ctx)
    recons = reconciliations(ctx, checks)
    checks = checks + warnings(ctx)
    record_recon(ctx, recons)
    record_checks(ctx, checks)

    # 2. any BLOCK check failed? then put gold back to how it was before this run
    failed = failed_blocks(checks)
    status = "SUCCESS"
    message = ""
    restored = []
    if failed:
        status = "FAILED_DQ"
        reasons = []
        for c in failed:
            reasons.append(f"{c['check']} on {c['table']} ({c['rows_failed']} rows)")
        message = "; ".join(reasons)
        restored = restore_gold(ctx)

    # 3. one summary row for this run in ops.pipeline_runs
    failed_warnings = []
    for c in checks:
        if c["severity"] == "WARN" and not c["passed"]:
            failed_warnings.append(c["check"])
    summary = {"cdc": load_state(ctx, "cdc_counts"), "inferred_customers": load_state(ctx, "inferred_customers"),
               "sales_dates": load_state(ctx, "mart_sales_dates"), "restored": restored,
               "warnings_failed": failed_warnings}
    run_row = ctx.spark.createDataFrame(
        [(ctx.run_id, ctx.ds, status, message, json.dumps(summary), datetime.utcnow())],
        "run_id string, ingest_date string, status string, message string, summary string, finished_at timestamp")
    append(ctx, run_row, ctx.t("ops", "pipeline_runs"))

    for c in checks:
        # 4. print every check in the job log, e.g. [PASS] BLOCK dim_customer: unique key customer_sk
        result = "PASS" if c["passed"] else "FAIL"
        extra = "" if c["passed"] else f" ({c['rows_failed']} rows)"
        print(f"[{result}] {c['severity']:<5} {c['table']}: {c['check']}{extra}")
    if failed:
        raise BlockingCheckFailed(f"{message}. Gold restored: {', '.join(restored) or 'nothing to restore'}")
    print(f"dq_and_reconcile {ctx.ds}: OK")


if __name__ == "__main__":
    run(ctx_from_args())
