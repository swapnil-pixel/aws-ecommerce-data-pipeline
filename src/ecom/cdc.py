"""
Task 3: cdc_dimensions. Find what changed in today's customer and product files and
apply it to the gold dimensions.

WHAT IS COMPARED WITH WHAT
    today's snapshot  = silver.customers_snapshot / silver.products_snapshot for ingest_date = today
                        (the whole list the shop sent today, one row per id, with an md5 hash)
    target            = the CURRENT rows of gold.dim_customer / gold.dim_product
    Nothing else is kept for the comparison: yesterday's state IS the gold dimension.

HOW (md5): silver computed record_hash = md5 of the tracked columns. Here we join the
snapshot to the current gold rows on the business key (FULL OUTER JOIN) and compare:
    in snapshot, not in gold                  -> I  insert (new customer)
    in both, hash differs                     -> U  update (something changed)
    in gold, not in snapshot                  -> D  delete (soft: the row is flagged, never removed)
    gold row is an inferred placeholder and
    the customer is now in the snapshot       -> F  fill (late-arriving customer)
    in both, same hash                        -> nothing to do
The decisions are saved in a staging table (ops.stage_<dimension>_changes) and logged
in ops.cdc_changes, then applied:
    dim_product   SCD Type 1: changed values overwrite the row
    dim_customer  SCD Type 2 on city, state, country, loyalty_tier: the old row is closed
                  (is_current = false, effective_to = today) and a new version is inserted.
                  Type 1 on name, email, phone, marketing_opt_in: overwritten on ALL versions.
    dim_coupon, dim_warehouse   overwritten (small reference lists)
    dim_date      made once

Safety:
    before anything changes, every gold table's Delta version is saved (task 6 restores to it)
    days must be processed in date order (SCD2 history depends on it)            BLOCK
    delete guard: stop if the snapshot is empty, has < 95% of the active rows,
    or would delete > 2% of them (override: --allow-mass-delete true)             BLOCK
    R6: active customers in gold = customers in today's snapshot                  BLOCK
"""

from datetime import date, datetime, timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common import (BlockingCheckFailed, Ctx, append, check, create_table, ctx_from_args, failed_blocks,
                    load_state, overwrite, read_day, recon, record_checks, record_recon, save_state, start)

GOLD_TABLES = ["dim_customer", "dim_product", "dim_coupon", "dim_warehouse", "dim_date",
               "fact_order_item", "fact_payment", "fact_shipment", "fact_return", "fact_web_session",
               "fact_inventory_daily", "mart_daily_sales", "mart_customer_360", "mart_funnel_daily",
               "mart_delivery_sla", "mart_inventory_health"]
FAR_PAST = "1900-01-01 00:00:00"        # effective_from of a customer's first version
FAR_FUTURE = "9999-12-31 00:00:00"      # effective_to of the current version
TYPE1_COLUMNS = ["first_name", "last_name", "email", "phone", "marketing_opt_in"]
TYPE2_COLUMNS = ["city", "state", "country", "loyalty_tier"]
DIM_CUSTOMER_COLUMNS = ["customer_sk", "customer_id", "first_name", "last_name", "email", "phone",
                        "marketing_opt_in", "city", "state", "country", "loyalty_tier", "signup_date",
                        "effective_from", "effective_to", "is_current", "is_deleted", "deleted_at",
                        "record_hash", "type1_hash", "version", "is_inferred", "loaded_at"]
HOLIDAYS = {"2026-11-08": "Diwali", "2026-12-25": "Christmas", "2027-01-01": "New Year", "2027-01-26": "Republic Day",
            "2027-03-22": "Holi", "2027-08-15": "Independence Day", "2027-10-02": "Gandhi Jayanti"}


def customer_sk(id_column: str, from_column: str):
    """Surrogate key of one customer VERSION: a hash of (customer_id, effective_from)."""
    return F.xxhash64(F.col(id_column), F.col(from_column).cast("string"))


def check_day_order(ctx: Ctx) -> None:
    """Refuse a day older than the last day loaded: SCD2 versions must be built in date order."""
    loads = ctx.t("ops", "dim_loads")
    if not ctx.exists(loads):
        return
    # the newest day already loaded into the dimensions
    last = ctx.spark.table(loads).agg(F.max("ingest_date")).first()[0]
    # today is older than that: refuse, record why, and stop
    if last is not None and ctx.d < last:
        record_checks(ctx, [check("gold", "dim_customer", "days processed in order", 0, passed=False,
                                  detail=f"last loaded {last}")])
        raise BlockingCheckFailed(f"{ctx.ds} is older than the last loaded day {last}. Restore dim_customer "
                                  "to before that day, then backfill oldest first.")


def delete_guard(ctx: Ctx, dimension: str, active: int, snapshot_rows: int, deletes: int, checks: list) -> None:
    """A half-delivered file looks like mass deletion. Stop before applying it."""
    if active == 0:          # first load: nothing to protect
        return
    # job parameter allow_mass_delete=true lets you approve a real mass delete
    allowed = str(ctx.options.get("allow_mass_delete", "false")).lower() == "true"
    # collect every rule that is broken, as readable text
    problems = []
    if snapshot_rows == 0:
        problems.append("snapshot is empty")
    if snapshot_rows < 0.95 * active:
        problems.append(f"snapshot has {snapshot_rows} rows, fewer than 95% of {active} active")
    if deletes > 0.02 * active:
        problems.append(f"{deletes} deletes is more than 2% of {active} active")
    detail = "; ".join(problems)
    if problems and allowed:
        detail = detail + " (allowed by --allow-mass-delete)"
    checks.append(check("gold", dimension, "delete guard", deletes, rows_checked=active,
                        passed=(not problems) or allowed, detail=detail))


def save_changes(ctx: Ctx, dimension: str, changes: DataFrame, key: str) -> DataFrame:
    """Save today's I/U/D/F decisions to ops.stage_<dimension>_changes (replaced every run)
    and add them to the history in ops.cdc_changes. Returns the saved rows."""
    # 1. replace the staging table with today's decisions, and read them back from it
    stage = ctx.t("ops", f"stage_{dimension}_changes")
    overwrite(ctx, changes, stage)
    saved = ctx.spark.table(stage)
    # 2. add them to the permanent CDC log (one row per changed key)
    log = saved.select(F.lit(ctx.run_id).alias("run_id"), F.lit(ctx.ds).cast("date").alias("ingest_date"),
                       F.lit("dim_" + dimension).alias("dimension"), F.col("op"), F.col(key).alias("business_key"),
                       F.col("old_hash"), F.col("new_hash"), F.current_timestamp().alias("logged_at"))
    append(ctx, log, ctx.t("ops", "cdc_changes"))
    return saved


def count_ops(changes: DataFrame, dimension: str) -> dict:
    """How many I, U, D, F today, e.g. {"I": 1, "U": 4, "D": 1}."""
    counts = {}
    # one row per code, e.g. (U, 4)
    for row in changes.groupBy("op").count().collect():
        counts[row["op"]] = row["count"]
    if counts:
        parts = []
        for op in sorted(counts):
            parts.append(f"{op}={counts[op]}")
        print(f"{dimension}: " + ", ".join(parts))
    else:
        print(f"{dimension}: no changes")
    return counts


# --------------------------------------------------------------------------
# dim_product: SCD Type 1 (keep only the latest values)
# --------------------------------------------------------------------------
def load_products(ctx: Ctx, checks: list) -> dict:
    """dim_product, SCD Type 1: compare today's product file with gold, save the decisions,
    check the deletes, then apply I/U/D in one MERGE. Returns the counts, e.g. {"U": 3}."""
    table = ctx.t("gold", "dim_product")
    # today's full product list (with its record_hash)
    snap = read_day(ctx, "silver", "products_snapshot").drop("ingest_date", "updated_at")

    if not ctx.exists(table):                          # first day: every product is new
        first = snap.withColumn("is_deleted", F.lit(False))
        first = first.withColumn("deleted_at", F.lit(None).cast("timestamp"))
        first = first.withColumn("first_loaded_at", F.current_timestamp())
        first = first.withColumn("last_changed_at", F.current_timestamp())
        create_table(ctx, first, table)
        return {"I": first.count()}

    # 1. compare today's snapshot with gold
    # gold's products with their stored hash; FULL OUTER JOIN keeps products on only one side
    current = ctx.spark.table(table).select("product_id", F.col("record_hash").alias("old_hash"), "is_deleted")
    compared = snap.withColumnRenamed("record_hash", "new_hash").join(current, "product_id", "full_outer")
    # decide I / U / D for each product (NULL = nothing to do)
    op = (F.when(F.col("old_hash").isNull(), "I")                                       # new product
           .when(F.col("new_hash").isNull() & ~F.col("is_deleted"), "D")                # gone from the file
           .when(F.col("new_hash").isNotNull()
                 & (F.col("is_deleted") | (F.col("new_hash") != F.col("old_hash"))), "U"))   # changed, or back
    changes = compared.withColumn("op", op).where(F.col("op").isNotNull())

    # 2. save the decisions, count them, check the deletes
    # products active before today (for the delete guard)
    active = current.where(~F.col("is_deleted")).count()
    # save the decisions to ops.stage_product_changes and ops.cdc_changes
    changes = save_changes(ctx, "product", changes, "product_id")
    counts = count_ops(changes, "dim_product")
    delete_guard(ctx, "dim_product", active, snap.count(), counts.get("D", 0), checks)
    if failed_blocks(checks):
        return counts

    # 3. apply them in one MERGE
    ctx.sql(f"""
        MERGE INTO {table} AS t
        USING {ctx.t("ops", "stage_product_changes")} AS s
        ON t.product_id = s.product_id
        WHEN MATCHED AND s.op = 'U' THEN UPDATE SET
            t.product_name = s.product_name, t.category = s.category, t.sub_category = s.sub_category,
            t.brand = s.brand, t.unit_price_inr = s.unit_price_inr, t.cost_price_inr = s.cost_price_inr,
            t.is_active = s.is_active, t.launched_date = s.launched_date, t.record_hash = s.new_hash,
            t.is_deleted = false, t.deleted_at = NULL, t.last_changed_at = current_timestamp()
        WHEN MATCHED AND s.op = 'D' THEN UPDATE SET
            t.is_deleted = true, t.deleted_at = current_timestamp(), t.last_changed_at = current_timestamp()
        WHEN NOT MATCHED AND s.op = 'I' THEN INSERT
            (product_id, product_name, category, sub_category, brand, unit_price_inr, cost_price_inr,
             is_active, launched_date, record_hash, is_deleted, deleted_at, first_loaded_at, last_changed_at)
            VALUES (s.product_id, s.product_name, s.category, s.sub_category, s.brand, s.unit_price_inr,
             s.cost_price_inr, s.is_active, s.launched_date, s.new_hash, false, NULL,
             current_timestamp(), current_timestamp())
    """)
    return counts


# --------------------------------------------------------------------------
# dim_customer: SCD Type 2 (keep history) + Type 1 columns
# --------------------------------------------------------------------------
def first_customer_load(ctx: Ctx, snap: DataFrame, table: str) -> dict:
    """First day: every customer gets version 1, valid from FAR_PAST to FAR_FUTURE."""
    # the columns dim_customer has but the snapshot does not are added one by one
    first = snap.withColumn("effective_from", F.to_timestamp(F.lit(FAR_PAST)))
    first = first.withColumn("effective_to", F.to_timestamp(F.lit(FAR_FUTURE)))
    first = first.withColumn("is_current", F.lit(True))
    first = first.withColumn("is_deleted", F.lit(False))
    first = first.withColumn("deleted_at", F.lit(None).cast("timestamp"))
    first = first.withColumn("version", F.lit(1))
    first = first.withColumn("is_inferred", F.lit(False))
    first = first.withColumn("loaded_at", F.current_timestamp())
    first = first.withColumn("customer_sk", customer_sk("customer_id", "effective_from"))
    first = first.select(*DIM_CUSTOMER_COLUMNS)
    create_table(ctx, first, table, cluster_by=["customer_id"])
    return {"I": first.count()}


def load_customers(ctx: Ctx, checks: list) -> dict:
    """dim_customer, SCD Type 2 (+ Type 1 columns): compare, save, check, then apply in 4 steps.
    Returns the counts, e.g. {"I": 1, "U": 4, "D": 1}."""
    table = ctx.t("gold", "dim_customer")
    # today's full customer list, with record_hash (Type 2 columns) and type1_hash
    snap = read_day(ctx, "silver", "customers_snapshot").drop("ingest_date", "updated_at")
    if not ctx.exists(table):
        return first_customer_load(ctx, snap, table)
    # a new version starts (and the old one ends) at midnight of the delivery day
    today_midnight = F.to_timestamp(F.lit(f"{ctx.ds} 00:00:00"))

    # 1. compare today's snapshot with the CURRENT version of each customer in gold
    dim = ctx.spark.table(table)
    current = dim.where("is_current").select(
        "customer_id", F.col("record_hash").alias("old_hash"), "is_inferred", F.col("is_deleted").alias("was_deleted"))
    # the highest version number per customer: the next version is this + 1
    last_version = dim.groupBy("customer_id").agg(F.max("version").alias("max_version"))
    compared = snap.withColumnRenamed("record_hash", "new_hash").join(current, "customer_id", "full_outer")
    compared = compared.join(last_version, "customer_id", "left")
    # customers only in the snapshot have no gold row: treat is_inferred NULL as false
    is_inferred = F.coalesce(F.col("is_inferred"), F.lit(False))
    op = (F.when(is_inferred & F.col("new_hash").isNotNull(), "F")                  # placeholder gets real values
           .when(is_inferred, F.lit(None))                                          # placeholder still waiting
           .when(F.col("old_hash").isNull(), "I")                                   # brand-new customer
           .when(F.col("new_hash").isNull() & ~F.col("was_deleted"), "D")           # gone from the snapshot
           .when(F.col("new_hash").isNotNull()
                 & ((F.col("new_hash") != F.col("old_hash")) | F.col("was_deleted")), "U"))   # changed, or came back
    changes = compared.withColumn("op", op).where(F.col("op").isNotNull())

    # 2. save the decisions, count them, check the deletes
    # real, active customers before today (for the delete guard)
    active = current.where(~F.col("is_inferred") & ~F.col("was_deleted")).count()
    changes = save_changes(ctx, "customer", changes, "customer_id")
    counts = count_ops(changes, "dim_customer")
    delete_guard(ctx, "dim_customer", active, snap.count(), counts.get("D", 0), checks)
    if failed_blocks(checks):
        return counts
    # steps 3 and 4 read the decisions from the staging table, not from gold (which they change)
    stage = ctx.t("ops", "stage_customer_changes")

    # 3. change the current rows: U = close the version, D = soft delete, F = fill the placeholder
    ctx.sql(f"""
        MERGE INTO {table} AS t
        USING (SELECT * FROM {stage} WHERE op IN ('U', 'D', 'F')) AS s
        ON t.customer_id = s.customer_id AND t.is_current = true
        WHEN MATCHED AND s.op = 'U' THEN UPDATE SET
            t.is_current = false, t.effective_to = TIMESTAMP'{ctx.ds} 00:00:00', t.loaded_at = current_timestamp()
        WHEN MATCHED AND s.op = 'D' THEN UPDATE SET
            t.is_deleted = true, t.deleted_at = current_timestamp(), t.loaded_at = current_timestamp()
        WHEN MATCHED AND s.op = 'F' THEN UPDATE SET
            t.first_name = s.first_name, t.last_name = s.last_name, t.email = s.email, t.phone = s.phone,
            t.marketing_opt_in = s.marketing_opt_in, t.city = s.city, t.state = s.state, t.country = s.country,
            t.loyalty_tier = s.loyalty_tier, t.signup_date = s.signup_date, t.type1_hash = s.type1_hash,
            t.record_hash = s.new_hash, t.is_inferred = false, t.loaded_at = current_timestamp()
    """)

    # 4. insert the new current version for I (version 1) and U (previous version + 1)
    # I and U rows from the staging table; the lines below fill in the SCD2 columns
    new_rows = ctx.spark.table(stage).where(F.col("op").isin("I", "U"))
    new_rows = new_rows.withColumn("effective_from", F.when(F.col("max_version").isNull(),
                                                            F.to_timestamp(F.lit(FAR_PAST)))
                                                      .otherwise(today_midnight))
    new_rows = new_rows.withColumn("effective_to", F.to_timestamp(F.lit(FAR_FUTURE)))
    new_rows = new_rows.withColumn("is_current", F.lit(True))
    new_rows = new_rows.withColumn("is_deleted", F.lit(False))
    new_rows = new_rows.withColumn("deleted_at", F.lit(None).cast("timestamp"))
    new_rows = new_rows.withColumn("version", F.coalesce(F.col("max_version"), F.lit(0)) + 1)
    new_rows = new_rows.withColumn("is_inferred", F.lit(False))
    new_rows = new_rows.withColumn("loaded_at", F.current_timestamp())
    new_rows = new_rows.withColumn("record_hash", F.col("new_hash"))
    new_rows = new_rows.withColumn("customer_sk", customer_sk("customer_id", "effective_from"))
    # same column order as the table, then add the rows
    append(ctx, new_rows.select(*DIM_CUSTOMER_COLUMNS), table)

    # 5. Type 1 columns (name, email, phone, opt-in): overwrite on EVERY version of the customer
    # give today's Type 1 values a name SQL can use
    snap.select("customer_id", *TYPE1_COLUMNS, "type1_hash").createOrReplaceTempView("customer_type1_today")
    ctx.sql(f"""
        MERGE INTO {table} AS t
        USING customer_type1_today AS s
        ON t.customer_id = s.customer_id
        WHEN MATCHED AND t.type1_hash <> s.type1_hash THEN UPDATE SET
            t.first_name = s.first_name, t.last_name = s.last_name, t.email = s.email, t.phone = s.phone,
            t.marketing_opt_in = s.marketing_opt_in, t.type1_hash = s.type1_hash
    """)
    return counts


# --------------------------------------------------------------------------
# Small dimensions
# --------------------------------------------------------------------------
def load_small_dimensions(ctx: Ctx) -> None:
    """dim_coupon and dim_warehouse: replaced with today's lists. dim_date: made once, never changed."""
    overwrite(ctx, read_day(ctx, "silver", "coupons").drop("ingest_date"), ctx.t("gold", "dim_coupon"))
    # the warehouses are taken from today's inventory file (one row each)
    warehouses = read_day(ctx, "silver", "inventory").select("warehouse_id", "warehouse_city", "region").distinct()
    overwrite(ctx, warehouses, ctx.t("gold", "dim_warehouse"))
    if ctx.exists(ctx.t("gold", "dim_date")):
        return
    rows = []
    # one row per day: key 20261210, the date, year, month, weekday, weekend flag, holiday name
    for i in range(730):                      # 2026-01-01 to 2027-12-31
        d = date(2026, 1, 1) + timedelta(days=i)
        rows.append((int(d.strftime("%Y%m%d")), d, d.year, d.month, d.strftime("%B"), d.day, d.strftime("%A"),
                     d.weekday() >= 5, HOLIDAYS.get(d.isoformat())))
    df = ctx.spark.createDataFrame(rows, "date_key int, date date, year int, month int, month_name string, day int, "
                                         "weekday string, is_weekend boolean, holiday string")
    overwrite(ctx, df, ctx.t("gold", "dim_date"))


def restore_gold(ctx: Ctx) -> list:
    """Put every gold table back to the version saved at the start of this run.
    A table created during this run is dropped. Returns what was done."""
    # the versions task 3 saved at the start of this run: {"dim_customer": 7, ...}
    before = load_state(ctx, "gold_versions_before") or {}
    actions = []
    for name in GOLD_TABLES:
        table = ctx.t("gold", name)
        if not ctx.exists(table):
            continue
        version = before.get(name)
        # the table did not exist before this run: remove it
        if version is None:
            ctx.sql(f"DROP TABLE {table}")
            actions.append(f"dropped {name}")
        # the table changed during this run: go back to the saved version (Delta time travel)
        elif ctx.version(table) != version:
            ctx.sql(f"RESTORE TABLE {table} TO VERSION AS OF {version}")
            actions.append(f"restored {name} to v{version}")
    loads = ctx.t("ops", "dim_loads")
    if ctx.exists(loads):
        # forget that this run loaded the dimensions
        ctx.sql(f"DELETE FROM {loads} WHERE run_id = '{ctx.run_id}'")
    return actions


def run(ctx: Ctx) -> None:
    """Task 3: save gold versions -> products -> customers -> small dims -> R6 -> restore if a BLOCK check failed."""
    start(ctx)
    check_day_order(ctx)
    # remember every gold table's version now, before anything changes
    versions = {}
    for name in GOLD_TABLES:
        versions[name] = ctx.version(ctx.t("gold", name))
    save_state(ctx, "gold_versions_before", versions)       # task 6 restores to these if a BLOCK check fails

    checks = []
    products = load_products(ctx, checks)
    # customers only if the products step passed its checks
    customers = {}
    if not failed_blocks(checks):
        customers = load_customers(ctx, checks)
    if not failed_blocks(checks):
        load_small_dimensions(ctx)
        # write down that this day's dimensions are loaded (used by check_day_order next time)
        loaded = ctx.spark.createDataFrame([("dim_customer", ctx.d, ctx.run_id, datetime.utcnow())],
                                           "dimension string, ingest_date date, run_id string, loaded_at timestamp")
        append(ctx, loaded, ctx.t("ops", "dim_loads"))
    save_state(ctx, "cdc_counts", {"dim_product": products, "dim_customer": customers})

    # R6: customers that are active in gold = customers in today's file
    dim = ctx.spark.table(ctx.t("gold", "dim_customer"))
    active_now = dim.where("is_current AND NOT is_inferred AND NOT is_deleted").count()
    snapshot_rows = read_day(ctx, "silver", "customers_snapshot").count()
    record_recon(ctx, [recon("R6", "dim_customer active rows = today's snapshot rows", snapshot_rows, active_now)])
    checks.append(check("gold", "dim_customer", "R6 active customers = snapshot", abs(snapshot_rows - active_now),
                        rows_checked=snapshot_rows, passed=snapshot_rows == active_now))
    record_checks(ctx, checks)

    # a BLOCK check failed: undo this run's changes to gold, then stop with a clear message
    failed = failed_blocks(checks)
    if failed:
        restored = restore_gold(ctx)
        reasons = []
        for c in failed:
            reasons.append(f"{c['check']} on {c['table']}: {c.get('detail', '')}")
        raise BlockingCheckFailed("; ".join(reasons) + f". Gold restored: {', '.join(restored) or 'nothing changed'}")
    print(f"cdc_dimensions {ctx.ds}: OK")


if __name__ == "__main__":
    run(ctx_from_args())
