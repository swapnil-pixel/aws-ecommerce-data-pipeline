"""The v2 data model as data: every silver/gold table, its columns, keys and how it is written.
build_data_model.py turns this into docs/data_model/ecom_v2.dbml (for dbdiagram.io) and the
data model page. Columns and types match ecom_dev in Unity Catalog (checked 2026-12-30).

Column roles: PK primary key, SK surrogate key, BK business (natural) key, FK foreign key,
DD degenerate dimension (an id kept on a fact without its own dimension table),
CDC column used to detect change, SCD column that manages history, T1 Type 1 (overwritten),
T2 Type 2 (creates a new version), PII personal data.
"""

M2, M4, MG, MM = "decimal(14,2)", "decimal(12,4)", "decimal(16,2)", "decimal(18,2)"


def c(name, typ, roles="", note=""):
    return {"name": name, "type": typ, "roles": roles.split(), "note": note}


GOLD = {
    "dim_customer": {
        "kind": "Dimension (SCD Type 2)", "grain": "one version of a customer",
        "pk": ["customer_sk"], "unique": [["customer_id", "effective_from"]],
        "cdc": "md5 of Type 2 columns (record_hash) and of Type 1 columns (type1_hash), compared with today's snapshot",
        "write": "MERGE on customer_id AND is_current: close old version / insert new / soft delete / fill inferred; then Type 1 MERGE on customer_id",
        "cluster": "customer_id",
        "cols": [c("customer_sk", "bigint", "PK SK", "xxhash64(customer_id, effective_from)"),
                 c("customer_id", "string", "BK", "id from the source; one row per version"),
                 c("first_name", "string", "T1 PII"), c("last_name", "string", "T1 PII"),
                 c("email", "string", "T1 PII"), c("phone", "string", "T1 PII"),
                 c("marketing_opt_in", "boolean", "T1"),
                 c("city", "string", "T2"), c("state", "string", "T2"), c("country", "string", "T2"),
                 c("loyalty_tier", "string", "T2"), c("signup_date", "date"),
                 c("effective_from", "timestamp", "SCD", "first moment this version is valid"),
                 c("effective_to", "timestamp", "SCD", "first moment it is no longer valid; 9999-12-31 if current"),
                 c("is_current", "boolean", "SCD", "exactly one true per customer"),
                 c("is_deleted", "boolean", "SCD", "soft delete: account closed, row stays current"),
                 c("deleted_at", "timestamp", "SCD"),
                 c("record_hash", "string", "CDC", "md5(city, state, country, loyalty_tier)"),
                 c("type1_hash", "string", "CDC", "md5(first_name, last_name, email, phone, marketing_opt_in)"),
                 c("version", "int", "SCD", "1, 2, 3 ... per customer"),
                 c("is_inferred", "boolean", "SCD", "placeholder for a late-arriving customer"),
                 c("loaded_at", "timestamp")]},
    "dim_product": {
        "kind": "Dimension (SCD Type 1)", "grain": "one product",
        "pk": ["product_id"], "cdc": "md5 of all descriptive columns (record_hash) vs today's snapshot",
        "write": "MERGE on product_id: update changed, insert new, soft delete missing",
        "cols": [c("product_id", "string", "PK BK"), c("product_name", "string", "T1"), c("category", "string", "T1"),
                 c("sub_category", "string", "T1"), c("brand", "string", "T1"),
                 c("unit_price_inr", M2, "T1", "list price today; the price paid is on fact_order_item"),
                 c("cost_price_inr", M2, "T1"), c("is_active", "boolean", "T1"), c("launched_date", "date"),
                 c("record_hash", "string", "CDC", "md5(name, category, sub_category, brand, prices, is_active)"),
                 c("is_deleted", "boolean", "SCD", "soft delete: discontinued"), c("deleted_at", "timestamp", "SCD"),
                 c("first_loaded_at", "timestamp"), c("last_changed_at", "timestamp")]},
    "dim_date": {
        "kind": "Dimension (static)", "grain": "one calendar day (2026-2027)", "pk": ["date_key"],
        "unique": [["date"]], "write": "generated once",
        "cols": [c("date_key", "int", "PK", "yyyymmdd, e.g. 20261210"), c("date", "date"), c("year", "int"),
                 c("month", "int"), c("month_name", "string"), c("day", "int"), c("weekday", "string"),
                 c("is_weekend", "boolean"), c("holiday", "string")]},
    "dim_coupon": {
        "kind": "Dimension (Type 1)", "grain": "one coupon", "pk": ["coupon_code"], "write": "overwritten daily",
        "cols": [c("coupon_code", "string", "PK BK"), c("discount_pct", "int"), c("min_order_value_inr", M2),
                 c("valid_from", "date", "", "range join: order_date between valid_from and valid_to"),
                 c("valid_to", "date")]},
    "dim_warehouse": {
        "kind": "Dimension (Type 1)", "grain": "one warehouse", "pk": ["warehouse_id"], "write": "overwritten daily",
        "cols": [c("warehouse_id", "string", "PK BK"), c("warehouse_city", "string"), c("region", "string")]},
    "fact_order_item": {
        "kind": "Fact (transaction)", "grain": "one order line", "pk": ["order_id", "line_no"],
        "cdc": "upsert: an incoming row replaces the stored one only if its updated_at is newer",
        "write": "MERGE on (order_id, line_no) WHEN s.updated_at > t.updated_at", "cluster": "order_date, product_id",
        "cols": [c("order_id", "string", "PK DD", "composite PK with line_no"), c("line_no", "int", "PK"),
                 c("customer_id", "string", "BK", "source id, kept for convenience"),
                 c("customer_sk", "bigint", "FK", "customer VERSION valid at order_ts (point-in-time join)"),
                 c("product_id", "string", "FK"), c("date_key", "int", "FK"), c("coupon_code", "string", "FK", "nullable"),
                 c("order_date", "date"), c("order_ts", "timestamp"), c("channel", "string"), c("currency", "string"),
                 c("quantity", "int"), c("unit_price", M2, "", "local currency"), c("discount", M2),
                 c("line_amount", M2, "", "quantity x unit_price - discount, local currency"),
                 c("fx_rate", M4, "", "INR per unit, as of order_date"), c("line_amount_inr", MG),
                 c("coupon_valid", "boolean"), c("coupon_discount_inr", MG), c("net_amount_inr", MG),
                 c("cost_inr", MG), c("margin_inr", MG), c("status", "string"),
                 c("updated_at", "timestamp", "CDC", "newer version wins"), c("ingest_date", "date")]},
    "fact_payment": {
        "kind": "Fact (event)", "grain": "one payment attempt or refund", "pk": ["payment_id"],
        "cdc": "upsert by payment_id, newer event_ts wins", "write": "MERGE on payment_id WHEN s.event_ts > t.event_ts",
        "cols": [c("payment_id", "string", "PK BK"), c("order_id", "string", "DD", "links to the order"),
                 c("attempt_no", "int"), c("method", "string"), c("amount", M2), c("currency", "string"),
                 c("amount_inr", MG), c("status", "string", "", "FAILED, CAPTURED or REFUNDED"),
                 c("failure_reason", "string"), c("event_ts", "timestamp", "CDC"), c("event_date", "date"),
                 c("date_key", "int", "FK"), c("ingest_date", "date")]},
    "fact_shipment": {
        "kind": "Fact (accumulating snapshot)", "grain": "one shipment, its milestones filled in over days",
        "pk": ["shipment_id"], "cdc": "milestone times from different days are combined (coalesce)",
        "write": "MERGE on shipment_id: keep known times, add new ones",
        "cols": [c("shipment_id", "string", "PK BK"), c("order_id", "string", "DD"), c("warehouse_id", "string", "FK"),
                 c("carrier", "string"), c("promised_delivery_date", "date"), c("packed_ts", "timestamp"),
                 c("shipped_ts", "timestamp"), c("delivered_ts", "timestamp"), c("delivered_date", "date"),
                 c("on_time", "boolean"), c("last_ingest_date", "date")]},
    "fact_return": {
        "kind": "Fact (event)", "grain": "one returned order line", "pk": ["return_id"],
        "cdc": "upsert by return_id, newer return_ts wins", "write": "MERGE on return_id WHEN s.return_ts > t.return_ts",
        "cols": [c("return_id", "string", "PK BK"), c("order_id", "string", "FK", "with line_no: composite FK"),
                 c("line_no", "int", "FK"), c("product_id", "string", "FK"), c("quantity_returned", "int"),
                 c("reason", "string"), c("refund_amount", M2), c("currency", "string"), c("refund_inr", MG),
                 c("return_ts", "timestamp", "CDC"), c("return_date", "date"), c("date_key", "int", "FK"),
                 c("ingest_date", "date")]},
    "fact_web_session": {
        "kind": "Fact (derived)", "grain": "one visit: clicks split by 30 minutes of inactivity", "pk": ["session_id"],
        "write": "replaceWhere ingest_date (sessions rebuilt per delivery day)", "cluster": "session_date",
        "cols": [c("session_id", "string", "PK", "visitor_id + session start"), c("visitor_id", "string"),
                 c("customer_id", "string", "BK", "logged-in visitors only; current customer"),
                 c("order_id", "string", "DD", "order placed in this session, if any"), c("device", "string"),
                 c("is_bot", "boolean"), c("session_start", "timestamp"), c("session_end", "timestamp"),
                 c("duration_sec", "bigint"), c("events", "bigint"), c("page_views", "bigint"),
                 c("reached_cart", "boolean"), c("reached_checkout", "boolean"), c("purchased", "boolean"),
                 c("session_date", "date"), c("date_key", "int", "FK"), c("ingest_date", "date")]},
    "fact_inventory_daily": {
        "kind": "Fact (periodic snapshot)", "grain": "one product in one warehouse on one day",
        "pk": ["snapshot_date", "product_id", "warehouse_id"], "write": "replaceWhere snapshot_date",
        "cols": [c("snapshot_date", "date", "PK"), c("product_id", "string", "PK FK"), c("warehouse_id", "string", "PK FK"),
                 c("date_key", "int", "FK"), c("stock_on_hand", "int"), c("reorder_level", "int"),
                 c("stock_out", "boolean"), c("below_reorder", "boolean"), c("is_suspect", "boolean")]},
}

MARTS = {
    "mart_daily_sales": {
        "kind": "Mart", "grain": "order_date x category x channel", "pk": ["order_date", "category", "channel"],
        "write": "replaceWhere every order_date the delivery touched",
        "cols": [c("order_date", "date", "PK"), c("category", "string", "PK"), c("channel", "string", "PK"),
                 c("date_key", "int", "FK"), c("orders", "bigint"), c("units", "bigint"), c("gross_inr", MM),
                 c("coupon_discount_inr", MM), c("net_inr", MM), c("margin_inr", MM), c("returns_inr", MM),
                 c("net_after_returns_inr", MM), c("avg_order_value_inr", MM)]},
    "mart_customer_360": {
        "kind": "Mart", "grain": "one customer", "pk": ["customer_id"], "write": "overwritten every run",
        "cols": [c("customer_id", "string", "PK BK"), c("first_order_date", "date"), c("last_order_date", "date"),
                 c("orders", "bigint"), c("net_spend_inr", MM), c("recency_days", "int"), c("r_score", "int"),
                 c("f_score", "int"), c("m_score", "int"), c("segment", "string"), c("cohort_month", "string"),
                 c("city", "string"), c("state", "string"), c("loyalty_tier", "string"), c("is_deleted", "boolean"),
                 c("is_inferred", "boolean"), c("as_of_date", "date")]},
    "mart_funnel_daily": {
        "kind": "Mart", "grain": "session_date x device", "pk": ["session_date", "device"],
        "write": "replaceWhere session dates of the delivery",
        "cols": [c("session_date", "date", "PK"), c("device", "string", "PK"), c("sessions", "bigint"),
                 c("cart_sessions", "bigint"), c("checkout_sessions", "bigint"), c("purchase_sessions", "bigint"),
                 c("cart_rate", "double"), c("checkout_rate", "double"), c("purchase_rate", "double"),
                 c("conversion_rate", "double")]},
    "mart_delivery_sla": {
        "kind": "Mart", "grain": "delivered_date x warehouse x carrier", "pk": ["delivered_date", "warehouse_id", "carrier"],
        "write": "replaceWhere delivered dates of the delivery",
        "cols": [c("delivered_date", "date", "PK"), c("warehouse_id", "string", "PK FK"), c("carrier", "string", "PK"),
                 c("delivered", "bigint"), c("on_time", "bigint"), c("on_time_pct", "double")]},
    "mart_inventory_health": {
        "kind": "Mart", "grain": "snapshot_date x product x warehouse", "pk": ["snapshot_date", "product_id", "warehouse_id"],
        "write": "replaceWhere snapshot_date",
        "cols": [c("snapshot_date", "date", "PK"), c("product_id", "string", "PK FK"), c("warehouse_id", "string", "PK FK"),
                 c("stock_on_hand", "int"), c("stock_out", "boolean"), c("below_reorder", "boolean"),
                 c("is_suspect", "boolean"), c("avg_daily_units", "double"), c("days_of_cover", "double")]},
}

# (from table.cols) -> (to table.cols), cardinality many-to-one unless noted; kind: fk | dd (degenerate) | bk (business key)
REFS = [
    ("fact_order_item", ["customer_sk"], "dim_customer", ["customer_sk"], "fk", "customer version at order time"),
    ("fact_order_item", ["product_id"], "dim_product", ["product_id"], "fk", ""),
    ("fact_order_item", ["date_key"], "dim_date", ["date_key"], "fk", ""),
    ("fact_order_item", ["coupon_code"], "dim_coupon", ["coupon_code"], "fk", "optional"),
    ("fact_return", ["order_id", "line_no"], "fact_order_item", ["order_id", "line_no"], "fk", "composite FK"),
    ("fact_return", ["product_id"], "dim_product", ["product_id"], "fk", ""),
    ("fact_return", ["date_key"], "dim_date", ["date_key"], "fk", ""),
    ("fact_payment", ["order_id"], "fact_order_item", ["order_id"], "dd", "same order (not unique on the line table)"),
    ("fact_payment", ["date_key"], "dim_date", ["date_key"], "fk", ""),
    ("fact_shipment", ["order_id"], "fact_order_item", ["order_id"], "dd", "same order"),
    ("fact_shipment", ["warehouse_id"], "dim_warehouse", ["warehouse_id"], "fk", ""),
    ("fact_web_session", ["order_id"], "fact_order_item", ["order_id"], "dd", "order placed in the session"),
    ("fact_web_session", ["customer_id"], "dim_customer", ["customer_id"], "bk", "business key: current version"),
    ("fact_web_session", ["date_key"], "dim_date", ["date_key"], "fk", ""),
    ("fact_inventory_daily", ["product_id"], "dim_product", ["product_id"], "fk", ""),
    ("fact_inventory_daily", ["warehouse_id"], "dim_warehouse", ["warehouse_id"], "fk", ""),
    ("fact_inventory_daily", ["date_key"], "dim_date", ["date_key"], "fk", ""),
    ("mart_daily_sales", ["date_key"], "dim_date", ["date_key"], "fk", ""),
    ("mart_customer_360", ["customer_id"], "dim_customer", ["customer_id"], "bk", "one row per customer"),
    ("mart_delivery_sla", ["warehouse_id"], "dim_warehouse", ["warehouse_id"], "fk", ""),
    ("mart_inventory_health", ["product_id"], "dim_product", ["product_id"], "fk", ""),
    ("mart_inventory_health", ["warehouse_id"], "dim_warehouse", ["warehouse_id"], "fk", ""),
]

# link columns that may be empty (checked against ecom_dev on 2026-12-30: 85% of order lines have no coupon,
# 80% of sessions place no order, 40% of sessions are anonymous). Every other link column is never null.
OPTIONAL_LINKS = {("fact_order_item", "coupon_code"), ("fact_web_session", "order_id"), ("fact_web_session", "customer_id")}

# silver: one partition per delivery day (ingest_date); key = how duplicates are removed
SILVER = [
    ("orders", ["ingest_date", "order_id"], "latest updated_at per order_id", "fact_order_item (with order_items)"),
    ("order_items", ["ingest_date", "order_id", "line_no"], "exploded from items[] of the kept order version", "fact_order_item"),
    ("payments", ["ingest_date", "payment_id"], "latest event_ts per payment_id", "fact_payment"),
    ("shipments", ["ingest_date", "shipment_id"], "status events pivoted to one row per shipment", "fact_shipment"),
    ("returns", ["ingest_date", "return_id"], "latest return_ts per return_id", "fact_return"),
    ("web_events", ["ingest_date", "event_id"], "one row per event_id", "fact_web_session"),
    ("customers_snapshot", ["ingest_date", "customer_id"], "one row per customer_id; record_hash + type1_hash added", "dim_customer (CDC)"),
    ("products_snapshot", ["ingest_date", "product_id"], "one row per product_id; record_hash added", "dim_product (CDC)"),
    ("coupons", ["ingest_date", "coupon_code"], "as delivered", "dim_coupon"),
    ("fx_rates", ["ingest_date", "rate_date", "currency"], "as delivered + INR = 1", "FX as-of join in gold"),
    ("inventory", ["ingest_date", "snapshot_date", "product_id", "warehouse_id"], "as delivered; is_suspect flag", "fact_inventory_daily, dim_warehouse"),
    ("quarantine", [], "rejected rows with reason and original record", "(not loaded)"),
]

OPS = [
    ("pipeline_runs", "run_id", "one row per run: status, message, summary"),
    ("dq_results", "run_id, table_name, check_name", "one row per check per run"),
    ("reconciliation", "run_id, check_id, description", "one row per reconciliation per run"),
    ("cdc_changes", "run_id, dimension, business_key", "every I / U / D / F found by CDC"),
    ("dim_loads", "dimension, ingest_date", "which snapshot days were loaded (in-order guard)"),
    ("run_state", "run_id, key", "values passed between tasks (gold versions before the run, touched dates)"),
]
