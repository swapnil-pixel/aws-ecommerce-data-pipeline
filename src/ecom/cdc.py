"""
Task 3: cdc_dimensions. Find what changed in today's snapshots and apply it to gold.

Before touching gold it records every gold table's Delta version (so task 6 can
restore them if a blocking check fails), and refuses to process a day older than
the last one loaded (SCD2 history must be built in date order).

Change detection (md5): today's snapshot vs the current dimension rows
    in snapshot, not in gold                  -> I  (insert)
    in both, record_hash differs              -> U  (update)
    in gold, not in snapshot                  -> D  (delete, soft)
    in both, same hash                        -> nothing

dim_product   SCD Type 1: changed values overwrite; deleted rows get is_deleted = true
dim_customer  SCD Type 2 on city, state, country, loyalty tier (close old row, insert new
              version); Type 1 on name, email, phone (overwrite on all versions); closed
              accounts are soft-deleted (row stays current, is_deleted = true; a returning
              customer gets a new version); inferred placeholders are filled in place
dim_coupon, dim_warehouse   overwritten (small reference data)
dim_date      generated once

Delete guard (BLOCK, override with --allow-mass-delete true): stop if the snapshot is
empty, has < 95% of the active rows, or would delete > 2% of them.
"""

from datetime import date, datetime, timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common import (BlockingCheckFailed, Ctx, append, failed_blocks, load_state, merge, overwrite, record_checks,
                    record_recon, save_state, start)

GOLD_TABLES = ["dim_customer", "dim_product", "dim_coupon", "dim_warehouse", "dim_date",
               "fact_order_item", "fact_payment", "fact_shipment", "fact_return", "fact_web_session",
               "fact_inventory_daily", "mart_daily_sales", "mart_customer_360", "mart_funnel_daily",
               "mart_delivery_sla", "mart_inventory_health"]
FAR_PAST = "1900-01-01 00:00:00"
FAR_FUTURE = "9999-12-31 00:00:00"
T1_COLS = ["first_name", "last_name", "email", "phone", "marketing_opt_in"]
T2_COLS = ["city", "state", "country", "loyalty_tier"]
HOLIDAYS = {"2026-11-08": "Diwali", "2026-12-25": "Christmas", "2027-01-01": "New Year", "2027-01-26": "Republic Day",
            "2027-03-22": "Holi", "2027-08-15": "Independence Day", "2027-10-02": "Gandhi Jayanti"}


def snapshot(ctx: Ctx, name: str) -> DataFrame:
    return ctx.spark.table(ctx.t("silver", name)).where(F.col("ingest_date") == F.lit(ctx.ds).cast("date"))


def check_order(ctx: Ctx) -> None:
    loads = ctx.t("ops", "dim_loads")
    if not ctx.exists(loads):
        return
    last = ctx.spark.table(loads).agg(F.max("ingest_date")).first()[0]
    if last is not None and ctx.d < last:
        record_checks(ctx, [{"layer": "gold", "table": "dim_customer", "check": "days processed in order",
                             "severity": "BLOCK", "passed": False, "detail": f"last loaded {last}"}])
        raise BlockingCheckFailed(f"{ctx.ds} is older than the last loaded day {last}. Restore dim_customer "
                                  "to before that day, then backfill oldest first.")


def delete_guard(ctx: Ctx, dim: str, active: int, snap: int, deletes: int, checks: list) -> None:
    if active == 0:          # first load: nothing to protect
        return
    allow = str(ctx.options.get("allow_mass_delete", "false")).lower() == "true"
    problems = []
    if snap == 0:
        problems.append("snapshot is empty")
    if snap < 0.95 * active:
        problems.append(f"snapshot has {snap} rows, fewer than 95% of {active} active")
    if deletes > 0.02 * active:
        problems.append(f"{deletes} deletes is more than 2% of {active} active")
    checks.append({"layer": "gold", "table": dim, "check": "delete guard", "rows_checked": active,
                   "rows_failed": deletes, "severity": "BLOCK", "passed": not problems or allow,
                   "detail": "; ".join(problems) + (" (allowed by --allow-mass-delete)" if problems and allow else "")})


def log_changes(ctx: Ctx, dim: str, changes: DataFrame, key: str) -> dict:
    counts = {r["op"]: r["count"] for r in changes.groupBy("op").count().collect()}
    append(ctx, changes.select(F.lit(ctx.run_id).alias("run_id"), F.lit(ctx.ds).cast("date").alias("ingest_date"),
                               F.lit(dim).alias("dimension"), F.col("op"), F.col(key).alias("business_key"),
                               F.col("old_hash"), F.col("new_hash"), F.current_timestamp().alias("logged_at")),
           ctx.t("ops", "cdc_changes"))
    print(f"{dim}: " + ", ".join(f"{k}={v}" for k, v in sorted(counts.items())) if counts else f"{dim}: no changes")
    return counts


# --------------------------------------------------------------------------
# dim_product: SCD Type 1
# --------------------------------------------------------------------------
def load_products(ctx: Ctx, checks: list) -> dict:
    table = ctx.t("gold", "dim_product")
    snap = snapshot(ctx, "products_snapshot").drop("ingest_date", "updated_at")
    now = F.current_timestamp()
    if not ctx.exists(table):
        first = snap.withColumn("is_deleted", F.lit(False)).withColumn("deleted_at", F.lit(None).cast("timestamp")) \
                    .withColumn("first_loaded_at", now).withColumn("last_changed_at", now)
        merge(ctx, first, table, "", "", "")
        return {"I": first.count()}
    cur = ctx.spark.table(table).select("product_id", F.col("record_hash").alias("old_hash"), "is_deleted")
    cmp = snap.withColumnRenamed("record_hash", "new_hash").join(cur, "product_id", "full_outer")
    op = (F.when(F.col("old_hash").isNull(), "I")
           .when(F.col("new_hash").isNull() & ~F.col("is_deleted"), "D")
           .when(F.col("new_hash").isNotNull() & (F.col("is_deleted") | (F.col("new_hash") != F.col("old_hash"))), "U"))
    changes = cmp.withColumn("op", op).where(F.col("op").isNotNull())
    active = cur.where(~F.col("is_deleted")).count()
    counts = log_changes(ctx, "dim_product", changes, "product_id")
    delete_guard(ctx, "dim_product", active, snap.count(), counts.get("D", 0), checks)
    if failed_blocks(checks):
        return counts
    src = changes.withColumnRenamed("new_hash", "record_hash")
    cols = ["product_name", "category", "sub_category", "brand", "unit_price_inr", "cost_price_inr", "is_active",
            "launched_date", "record_hash"]
    sets = ", ".join(f"t.{c} = s.{c}" for c in cols)
    ins_cols = ["product_id"] + cols + ["is_deleted", "deleted_at", "first_loaded_at", "last_changed_at"]
    ins_vals = ["s." + c for c in ["product_id"] + cols] + ["false", "NULL", "current_timestamp()", "current_timestamp()"]
    merge(ctx, src, table, "t.product_id = s.product_id",
          f"WHEN MATCHED AND s.op = 'U' THEN UPDATE SET {sets}, t.is_deleted = false, t.deleted_at = NULL, "
          f"t.last_changed_at = current_timestamp() "
          f"WHEN MATCHED AND s.op = 'D' THEN UPDATE SET t.is_deleted = true, t.deleted_at = current_timestamp(), "
          f"t.last_changed_at = current_timestamp()",
          f"WHEN NOT MATCHED AND s.op = 'I' THEN INSERT ({', '.join(ins_cols)}) VALUES ({', '.join(ins_vals)})")
    return counts


# --------------------------------------------------------------------------
# dim_customer: SCD Type 2 (+ Type 1 columns)
# --------------------------------------------------------------------------
DIM_CUSTOMER_COLS = ["customer_sk", "customer_id", "first_name", "last_name", "email", "phone", "marketing_opt_in",
                     "city", "state", "country", "loyalty_tier", "signup_date", "effective_from", "effective_to",
                     "is_current", "is_deleted", "deleted_at", "record_hash", "type1_hash", "version", "is_inferred",
                     "loaded_at"]


def customer_sk(id_col: str, from_col: str):
    return F.xxhash64(F.col(id_col), F.col(from_col).cast("string"))


def load_customers(ctx: Ctx, checks: list) -> dict:
    table = ctx.t("gold", "dim_customer")
    snap = snapshot(ctx, "customers_snapshot").drop("ingest_date", "updated_at")
    batch_ts = F.to_timestamp(F.lit(f"{ctx.ds} 00:00:00"))
    if not ctx.exists(table):
        first = (snap.withColumn("effective_from", F.to_timestamp(F.lit(FAR_PAST)))
                 .withColumn("effective_to", F.to_timestamp(F.lit(FAR_FUTURE)))
                 .withColumn("is_current", F.lit(True)).withColumn("is_deleted", F.lit(False))
                 .withColumn("deleted_at", F.lit(None).cast("timestamp")).withColumn("version", F.lit(1))
                 .withColumn("is_inferred", F.lit(False)).withColumn("loaded_at", F.current_timestamp())
                 .withColumn("customer_sk", customer_sk("customer_id", "effective_from"))
                 .select(*DIM_CUSTOMER_COLS))
        merge(ctx, first, table, "", "", "", cluster_by=["customer_id"])
        return {"I": first.count()}

    dim = ctx.spark.table(table)
    cur = dim.where("is_current").select("customer_id", F.col("record_hash").alias("old_hash"), "is_inferred",
                                         F.col("is_deleted").alias("was_deleted"))
    last_version = dim.groupBy("customer_id").agg(F.max("version").alias("max_version"))
    cmp = (snap.withColumnRenamed("record_hash", "new_hash").join(cur, "customer_id", "full_outer")
           .join(last_version, "customer_id", "left"))
    inferred = F.coalesce(F.col("is_inferred"), F.lit(False))
    op = (F.when(inferred & F.col("new_hash").isNotNull(), "F")                     # placeholder gets its real values
           .when(inferred, F.lit(None))                                             # placeholder still waiting: leave it
           .when(F.col("old_hash").isNull(), "I")                                   # brand-new customer
           .when(F.col("new_hash").isNull() & ~F.col("was_deleted"), "D")           # gone from the snapshot
           .when(F.col("new_hash").isNotNull() & ((F.col("new_hash") != F.col("old_hash"))
                                                  | F.col("was_deleted")), "U"))   # changed, or came back
    changes = cmp.withColumn("op", op).where(F.col("op").isNotNull())
    active = cur.where(~F.col("is_inferred") & ~F.col("was_deleted")).count()
    counts = log_changes(ctx, "dim_customer", changes, "customer_id")
    delete_guard(ctx, "dim_customer", active, snap.count(), counts.get("D", 0), checks)
    if failed_blocks(checks):
        return counts

    attrs = T1_COLS + T2_COLS + ["signup_date", "type1_hash"]
    new_rows = (changes.where(F.col("op").isin("I", "U"))
                .withColumn("effective_from", F.when(F.col("max_version").isNull(), F.to_timestamp(F.lit(FAR_PAST)))
                                               .otherwise(batch_ts))
                .withColumn("effective_to", F.to_timestamp(F.lit(FAR_FUTURE)))
                .withColumn("is_current", F.lit(True)).withColumn("is_deleted", F.lit(False))
                .withColumn("deleted_at", F.lit(None).cast("timestamp"))
                .withColumn("version", F.coalesce(F.col("max_version"), F.lit(0)) + 1)
                .withColumn("is_inferred", F.lit(False)).withColumn("loaded_at", F.current_timestamp())
                .withColumn("record_hash", F.col("new_hash"))
                .withColumn("customer_sk", customer_sk("customer_id", "effective_from"))
                .select(*DIM_CUSTOMER_COLS).withColumn("op", F.lit("I")).withColumn("merge_key", F.lit(None).cast("string")))
    closing = (changes.where(F.col("op").isin("U", "D", "F")).select(
        "customer_id", "op", F.col("new_hash").alias("record_hash"), *attrs)
        .withColumn("merge_key", F.col("customer_id")).withColumn("effective_to", batch_ts))
    src = closing.unionByName(new_rows, allowMissingColumns=True)
    fill = ", ".join(f"t.{c} = s.{c}" for c in attrs)
    merge(ctx, src, table, "t.customer_id = s.merge_key AND t.is_current = true",
          "WHEN MATCHED AND s.op = 'U' THEN UPDATE SET t.is_current = false, t.effective_to = s.effective_to, "
          "t.loaded_at = current_timestamp() "
          "WHEN MATCHED AND s.op = 'D' THEN UPDATE SET t.is_deleted = true, t.deleted_at = current_timestamp(), "
          "t.loaded_at = current_timestamp() "                       # soft delete: the row stays current
          f"WHEN MATCHED AND s.op = 'F' THEN UPDATE SET {fill}, t.record_hash = s.record_hash, "
          "t.is_inferred = false, t.loaded_at = current_timestamp()",
          f"WHEN NOT MATCHED AND s.merge_key IS NULL THEN INSERT ({', '.join(DIM_CUSTOMER_COLS)}) "
          f"VALUES ({', '.join('s.' + c for c in DIM_CUSTOMER_COLS)})")

    # Type 1 columns (name, email, phone): overwrite on every version of the customer
    t1 = snap.select("customer_id", *T1_COLS, "type1_hash")
    merge(ctx, t1, table, "t.customer_id = s.customer_id",
          "WHEN MATCHED AND t.type1_hash <> s.type1_hash THEN UPDATE SET "
          + ", ".join(f"t.{c} = s.{c}" for c in T1_COLS) + ", t.type1_hash = s.type1_hash", "")
    return counts


# --------------------------------------------------------------------------
# Small dimensions
# --------------------------------------------------------------------------
def load_small(ctx: Ctx) -> None:
    overwrite(ctx, snapshot(ctx, "coupons").drop("ingest_date"), ctx.t("gold", "dim_coupon"))
    wh = snapshot(ctx, "inventory").select("warehouse_id", "warehouse_city", "region").distinct()
    overwrite(ctx, wh, ctx.t("gold", "dim_warehouse"))
    if not ctx.exists(ctx.t("gold", "dim_date")):
        start_d, days = date(2026, 1, 1), 730
        rows = []
        for i in range(days):
            d = start_d + timedelta(days=i)
            rows.append((int(d.strftime("%Y%m%d")), d, d.year, d.month, d.strftime("%B"), d.day, d.strftime("%A"),
                         d.weekday() >= 5, HOLIDAYS.get(d.isoformat())))
        df = ctx.spark.createDataFrame(rows, "date_key int, date date, year int, month int, month_name string, day int, "
                                             "weekday string, is_weekend boolean, holiday string")
        overwrite(ctx, df, ctx.t("gold", "dim_date"))


def restore_gold(ctx: Ctx) -> list:
    before = load_state(ctx, "gold_versions_before") or {}
    actions = []
    for name in GOLD_TABLES:
        table = ctx.t("gold", name)
        if not ctx.exists(table):
            continue
        version = before.get(name)
        if version is None:
            ctx.sql(f"DROP TABLE {table}")
            actions.append(f"dropped {name}")
        elif ctx.version(table) != version:
            ctx.sql(f"RESTORE TABLE {table} TO VERSION AS OF {version}")
            actions.append(f"restored {name} to v{version}")
    loads = ctx.t("ops", "dim_loads")
    if ctx.exists(loads):
        ctx.sql(f"DELETE FROM {loads} WHERE run_id = '{ctx.run_id}'")
    return actions


def run(ctx: Ctx) -> None:
    start(ctx)
    check_order(ctx)
    versions = {t: ctx.version(ctx.t("gold", t)) for t in GOLD_TABLES}
    save_state(ctx, "gold_versions_before", versions)       # task 6 restores to these if a BLOCK check fails

    checks = []
    products = load_products(ctx, checks)
    customers = load_customers(ctx, checks) if not failed_blocks(checks) else {}
    if not failed_blocks(checks):
        load_small(ctx)
        append(ctx, ctx.spark.createDataFrame([("dim_customer", ctx.d, ctx.run_id, datetime.utcnow())],
                                              "dimension string, ingest_date date, run_id string, loaded_at timestamp"),
               ctx.t("ops", "dim_loads"))
    save_state(ctx, "cdc_counts", {"dim_product": products, "dim_customer": customers})

    # R6: active customers yesterday + inserts - deletes = active today = snapshot rows
    dim = ctx.spark.table(ctx.t("gold", "dim_customer"))
    active_now = dim.where("is_current AND NOT is_inferred AND NOT is_deleted").count()
    snap_rows = snapshot(ctx, "customers_snapshot").count()
    record_recon(ctx, [{"check_id": "R6", "description": "dim_customer active rows = today's snapshot rows",
                        "expected": snap_rows, "actual": active_now, "tolerance": 0}])
    checks.append({"layer": "gold", "table": "dim_customer", "check": "R6 active customers = snapshot",
                   "rows_checked": snap_rows, "rows_failed": abs(snap_rows - active_now), "severity": "BLOCK",
                   "passed": snap_rows == active_now})
    record_checks(ctx, checks)
    blocks = failed_blocks(checks)
    if blocks:
        restored = restore_gold(ctx)
        raise BlockingCheckFailed("; ".join(f"{b['check']} on {b['table']}: {b.get('detail', '')}" for b in blocks)
                                  + f". Gold restored: {', '.join(restored) or 'nothing changed'}")
    print(f"cdc_dimensions {ctx.ds}: OK")


if __name__ == "__main__":
    run(Ctx.from_args())
