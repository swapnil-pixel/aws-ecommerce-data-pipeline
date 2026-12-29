"""
Task 6: dq_and_reconcile. Check gold, reconcile it, record the run, and undo it if needed.

Gold checks (BLOCK unless marked WARN):
    unique keys in every fact and dimension
    SCD2: at most one current row per customer; versions do not overlap or leave gaps
    every fact row has its customer, product and date
    every order line has an FX rate; no negative net amounts
    R4  every order line of the day is in fact_order_item
    R5  money of the day's order lines is the same in silver and gold (local currency)
    R7  mart_daily_sales net = facts net for every rebuilt date
    WARN: today's new orders within +/-40% of the 7-day average
    WARN: captured payment per order = order amount

Write-audit-publish: if any BLOCK check fails, every gold table is restored to the
version recorded by task 3 before the run (tables created by this run are dropped),
so the dashboard keeps yesterday's correct numbers. Then the task fails.
"""

import json
from datetime import datetime

from pyspark.sql import Window
from pyspark.sql import functions as F

from common import BlockingCheckFailed, Ctx, append, failed_blocks, load_state, record_checks, record_recon, start
from cdc import restore_gold


def check(name, table, failed, severity="BLOCK", checked=0, detail=""):
    return {"layer": "gold", "table": table, "check": name, "rows_checked": checked, "rows_failed": failed,
            "severity": severity, "passed": failed == 0, "detail": detail}


def duplicates(ctx: Ctx, table: str, keys: list) -> int:
    t = ctx.spark.table(ctx.t("gold", table))
    return t.groupBy(*keys).count().where("count > 1").count()


def gold_checks(ctx: Ctx) -> list:
    g = lambda n: ctx.spark.table(ctx.t("gold", n))
    day = F.col("ingest_date") == F.lit(ctx.ds).cast("date")
    out = []
    for table, keys in [("dim_customer", ["customer_sk"]), ("dim_product", ["product_id"]),
                        ("fact_order_item", ["order_id", "line_no"]), ("fact_payment", ["payment_id"]),
                        ("fact_shipment", ["shipment_id"]), ("fact_return", ["return_id"]),
                        ("fact_web_session", ["session_id"])]:
        out.append(check("unique key " + "+".join(keys), table, duplicates(ctx, table, keys)))

    dim = g("dim_customer")
    out.append(check("one current row per customer", "dim_customer",
                     dim.where("is_current").groupBy("customer_id").count().where("count > 1").count()))
    w = Window.partitionBy("customer_id").orderBy("effective_from")
    broken = (dim.withColumn("next_from", F.lead("effective_from").over(w))
                 .where(F.col("next_from").isNotNull() & (F.col("effective_to") != F.col("next_from"))).count())
    out.append(check("SCD2 versions do not overlap or leave gaps", "dim_customer", broken))

    items = g("fact_order_item").where(day)
    n_items = items.count()
    out.append(check("order lines have a customer version", "fact_order_item",
                     items.where(F.col("customer_sk").isNull()).count(), checked=n_items))
    out.append(check("order lines have a known product", "fact_order_item",
                     items.join(g("dim_product"), "product_id", "left_anti").count(), "WARN", n_items))
    out.append(check("order lines have a date in dim_date", "fact_order_item",
                     items.join(g("dim_date").select("date_key"), "date_key", "left_anti").count(), checked=n_items))
    out.append(check("every order line has an FX rate", "fact_order_item",
                     items.where(F.col("fx_rate").isNull()).count(), checked=n_items))
    out.append(check("no negative net amounts", "fact_order_item",
                     items.where(F.col("net_amount_inr") < 0).count(), checked=n_items))
    return out


def reconciliations(ctx: Ctx, checks: list) -> list:
    day = F.col("ingest_date") == F.lit(ctx.ds).cast("date")
    silver = ctx.spark.table(ctx.t("silver", "order_items")).where(day)
    fact = ctx.spark.table(ctx.t("gold", "fact_order_item"))
    n_silver = silver.count()
    found = silver.join(fact.select("order_id", "line_no"), ["order_id", "line_no"]).count()
    same_version = silver.alias("s").join(fact.alias("f"), ["order_id", "line_no"]) \
                         .where(F.col("f.updated_at") >= F.col("s.updated_at"))
    s_amount = float(silver.agg(F.sum("line_amount")).first()[0] or 0)
    g_amount = float(same_version.agg(F.sum("f.line_amount")).first()[0] or 0)
    recon = [
        {"check_id": "R4", "description": "order lines of the day present in fact_order_item",
         "expected": n_silver, "actual": found, "tolerance": 0},
        {"check_id": "R5", "description": "order line amounts (local currency): silver = gold",
         "expected": s_amount, "actual": g_amount, "tolerance": 0.01},
    ]
    checks.append(check("R4 order lines reached gold", "fact_order_item", n_silver - found, checked=n_silver))
    checks.append(check("R5 money silver = gold", "fact_order_item", 0 if abs(s_amount - g_amount) <= 0.01 else 1))

    dates = load_state(ctx, "mart_sales_dates") or []
    if dates:
        literals = ", ".join("DATE'" + d + "'" for d in dates)
        mart_net = float(ctx.spark.table(ctx.t("gold", "mart_daily_sales")).where(f"order_date IN ({literals})")
                         .agg(F.sum("net_inr")).first()[0] or 0)
        fact_net = float(fact.where(f"order_date IN ({literals})").where(F.col("status") != "CANCELLED")
                         .agg(F.sum("net_amount_inr")).first()[0] or 0)
        recon.append({"check_id": "R7", "description": "mart_daily_sales net = facts net for rebuilt dates",
                      "expected": fact_net, "actual": mart_net, "tolerance": 1.0})
        checks.append(check("R7 mart = facts", "mart_daily_sales", 0 if abs(mart_net - fact_net) <= 1.0 else 1))
    return recon


def warnings(ctx: Ctx) -> list:
    orders = ctx.spark.table(ctx.t("silver", "orders")).where(F.col("status") == "PLACED")
    per_day = {r["ingest_date"].isoformat(): r["count"] for r in orders.groupBy("ingest_date").count().collect()}
    today = per_day.pop(ctx.ds, 0)
    previous = [v for k, v in per_day.items() if k < ctx.ds][-7:]
    out = []
    if previous:
        avg = sum(previous) / len(previous)
        ok = abs(today - avg) <= 0.4 * avg
        out.append(check("new orders within 40% of 7-day average", "silver.orders", 0 if ok else 1, "WARN",
                         today, f"today {today}, average {avg:.0f}"))
    pay = ctx.spark.table(ctx.t("silver", "payments")).where(F.col("ingest_date") == F.lit(ctx.ds).cast("date")) \
             .where(F.col("status") == "CAPTURED").groupBy("order_id").agg(F.sum("amount").alias("paid"))
    amounts = ctx.spark.table(ctx.t("silver", "orders")).select("order_id", "order_amount")
    mismatch = pay.join(amounts, "order_id").where(F.abs(F.col("paid") - F.col("order_amount")) > 1).count()
    out.append(check("captured payment = order amount", "fact_payment", mismatch, "WARN"))
    return out


def run(ctx: Ctx) -> None:
    start(ctx)
    checks = gold_checks(ctx)
    recon = reconciliations(ctx, checks)
    checks += warnings(ctx)
    record_recon(ctx, recon)
    record_checks(ctx, checks)

    blocks = failed_blocks(checks)
    status, message, restored = "SUCCESS", "", []
    if blocks:
        status = "FAILED_DQ"
        message = "; ".join(f"{b['check']} on {b['table']} ({b['rows_failed']} rows)" for b in blocks)
        restored = restore_gold(ctx)
    summary = {"cdc": load_state(ctx, "cdc_counts"), "inferred_customers": load_state(ctx, "inferred_customers"),
               "sales_dates": load_state(ctx, "mart_sales_dates"), "restored": restored,
               "warnings_failed": [c["check"] for c in checks if c["severity"] == "WARN" and not c["passed"]]}
    run_row = ctx.spark.createDataFrame(
        [(ctx.run_id, ctx.ds, status, message, json.dumps(summary), datetime.utcnow())],
        "run_id string, ingest_date string, status string, message string, summary string, finished_at timestamp")
    append(ctx, run_row, ctx.t("ops", "pipeline_runs"))
    for c in checks:
        print(f"[{'PASS' if c['passed'] else 'FAIL'}] {c['severity']:<5} {c['table']}: {c['check']}"
              + (f" ({c['rows_failed']} rows)" if not c["passed"] else ""))
    if blocks:
        raise BlockingCheckFailed(f"{message}. Gold restored: {', '.join(restored) or 'nothing to restore'}")
    print(f"dq_and_reconcile {ctx.ds}: OK")


if __name__ == "__main__":
    run(Ctx.from_args())
