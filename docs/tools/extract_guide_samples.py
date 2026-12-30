"""Pull real example rows from ecom_dev (demo run) for the per-file code guides.
Writes docs/code-guides/sample_data.json. Run: python3 docs/tools/extract_guide_samples.py"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tools"))
from dbsql import execute  # noqa: E402

C = "ecom_dev"
Q = {
 # ingest
 "bronze_order": f"SELECT _ingest_date, order_id, status, currency, updated_at, items, element_at(split(_source_file,'/'),-1) AS _source_file FROM {C}.bronze.orders_raw WHERE order_id='ORD-20261212-00000013' ORDER BY _ingest_date",
 "recon_r1": f"SELECT check_id, description, expected, actual, passed FROM {C}.ops.reconciliation WHERE ingest_date='2026-12-11' AND check_id IN ('R1','R2') ORDER BY check_id, description",
 # silver
 "quarantine": f"SELECT ingest_date, dataset, reason, substr(record,1,110) AS record FROM {C}.silver.quarantine ORDER BY ingest_date",
 "dup_orders": f"SELECT order_id, status, updated_at, count(*) AS copies FROM {C}.bronze.orders_raw WHERE _ingest_date='2026-12-11' GROUP BY 1,2,3 HAVING count(*)>1 ORDER BY 1 LIMIT 4",
 "messy_email": f"SELECT b.customer_id, concat('[', b.email, ']') AS email_in_file, s.email AS email_in_silver FROM {C}.bronze.customers_raw b JOIN {C}.silver.customers_snapshot s ON b.customer_id=s.customer_id AND b._ingest_date=s.ingest_date WHERE b._ingest_date='2026-12-12' AND b.email<>s.email LIMIT 3",
 "order_header": f"SELECT order_id, customer_id, order_date, currency, status, n_lines, order_amount FROM {C}.silver.orders WHERE order_id='ORD-20261212-00000031' AND ingest_date='2026-12-12'",
 "order_lines": f"SELECT order_id, line_no, product_id, quantity, unit_price, discount, line_amount FROM {C}.silver.order_items WHERE order_id='ORD-20261212-00000031' AND ingest_date='2026-12-12' ORDER BY line_no",
 "ship_events": f"SELECT _ingest_date, shipment_id, status, status_ts FROM {C}.bronze.shipments_raw WHERE shipment_id='SHP-20261210-00000065' ORDER BY status_ts",
 "ship_silver": f"SELECT ingest_date, shipment_id, packed_ts, shipped_ts, delivered_ts FROM {C}.silver.shipments WHERE shipment_id='SHP-20261210-00000065' ORDER BY ingest_date",
 "ship_gold": f"SELECT shipment_id, packed_ts, shipped_ts, delivered_ts, promised_delivery_date, on_time FROM {C}.gold.fact_shipment WHERE shipment_id='SHP-20261210-00000065'",
 "r3": f"SELECT description, expected, actual, passed FROM {C}.ops.reconciliation WHERE ingest_date='2026-12-11' AND check_id='R3' ORDER BY description",
 "snapshot_c16": f"SELECT ingest_date, customer_id, city, state, loyalty_tier, record_hash FROM {C}.silver.customers_snapshot WHERE customer_id='C0000016' AND ingest_date<='2026-12-11' ORDER BY ingest_date",
 # cdc
 "cdc_1211": f"SELECT dimension, op, business_key, old_hash, new_hash FROM {C}.ops.cdc_changes WHERE ingest_date='2026-12-11' ORDER BY dimension, op, business_key",
 "stage_cust": f"SELECT customer_id, city, loyalty_tier, old_hash, new_hash, was_deleted, max_version, op FROM {C}.ops.stage_customer_changes ORDER BY op, customer_id",
 "hist_1211": f"SELECT customer_id, version, city, loyalty_tier, effective_from, effective_to, is_current, is_deleted FROM {C}.gold.dim_customer WHERE customer_id IN ('C0000016','C0000022','C0000007','C0000100') ORDER BY customer_id, version",
 "c101": f"SELECT customer_id, version, city, loyalty_tier, effective_from, is_current, is_inferred FROM {C}.gold.dim_customer WHERE customer_id='C0000101'",
 "products_cdc": f"SELECT p.product_id, p.product_name, p.unit_price_inr, p.is_deleted, p.deleted_at IS NOT NULL AS has_deleted_at FROM {C}.gold.dim_product p WHERE p.product_id IN ('P00010','P00012','P00051') ORDER BY 1",
 "price_change": f"SELECT ingest_date, product_id, unit_price_inr, record_hash FROM {C}.silver.products_snapshot WHERE product_id='P00012' AND ingest_date IN ('2026-12-11','2026-12-12') ORDER BY 1",
 "guard": f"SELECT ingest_date, table_name, check_name, rows_checked, rows_failed, passed FROM {C}.ops.dq_results WHERE check_name IN ('delete guard','R6 active customers = snapshot') ORDER BY ingest_date, table_name",
 # gold
 "pit": f"SELECT f.order_id, f.order_ts, d.version, d.city, f.customer_sk FROM {C}.gold.fact_order_item f JOIN {C}.gold.dim_customer d ON f.customer_sk=d.customer_sk WHERE f.customer_id='C0000016' AND f.line_no=1 ORDER BY f.order_ts",
 "fx_sgd": f"SELECT rate_date, currency, inr_per_unit FROM {C}.silver.fx_rates WHERE currency='SGD' ORDER BY 1",
 "fact_line": f"SELECT order_id, line_no, currency, line_amount, fx_rate, line_amount_inr, coupon_code, coupon_valid, coupon_discount_inr, net_amount_inr, cost_inr, margin_inr FROM {C}.gold.fact_order_item WHERE order_id IN ('ORD-20261212-00000013') ORDER BY 1,2",
 "coupon_lines": f"SELECT order_id, order_date, coupon_code, coupon_valid, line_amount_inr, coupon_discount_inr, net_amount_inr FROM {C}.gold.fact_order_item WHERE coupon_code IS NOT NULL AND line_no=1 ORDER BY coupon_valid DESC, order_id LIMIT 4",
 "session": f"SELECT session_id, visitor_id, session_start, session_end, duration_sec, events, page_views, reached_cart, reached_checkout, purchased FROM {C}.gold.fact_web_session WHERE purchased AND NOT is_bot AND events BETWEEN 5 AND 7 ORDER BY session_id LIMIT 1",
 # marts
 "mart_sales": f"SELECT order_date, category, channel, orders, units, gross_inr, net_inr, returns_inr, margin_inr FROM {C}.gold.mart_daily_sales WHERE order_date='2026-12-12' ORDER BY net_inr DESC LIMIT 5",
 "c360": f"SELECT customer_id, orders, net_spend_inr, recency_days, r_score, f_score, m_score, segment, city FROM {C}.gold.mart_customer_360 ORDER BY net_spend_inr DESC LIMIT 5",
 "funnel": f"SELECT session_date, device, sessions, cart_sessions, checkout_sessions, purchase_sessions, conversion_rate FROM {C}.gold.mart_funnel_daily WHERE session_date='2026-12-12' ORDER BY sessions DESC",
 "sla": f"SELECT delivered_date, warehouse_id, carrier, delivered, on_time, on_time_pct FROM {C}.gold.mart_delivery_sla WHERE delivered_date='2026-12-13' ORDER BY delivered DESC LIMIT 5",
 "inv": f"SELECT product_id, warehouse_id, stock_on_hand, stock_out, below_reorder, avg_daily_units, days_of_cover FROM {C}.gold.mart_inventory_health WHERE snapshot_date='2026-12-13' ORDER BY stock_on_hand LIMIT 5",
 # dq
 "dq_sample": f"SELECT ingest_date, layer, table_name, check_name, severity, rows_checked, rows_failed, passed FROM {C}.ops.dq_results WHERE ingest_date='2026-12-13' AND layer='gold' ORDER BY severity, table_name, check_name",
 "recon_gold": f"SELECT check_id, description, expected, actual, difference, passed FROM {C}.ops.reconciliation WHERE ingest_date='2026-12-13' AND check_id IN ('R4','R5','R6','R7') ORDER BY 1",
 "runs": f"SELECT ingest_date, status, summary FROM {C}.ops.pipeline_runs ORDER BY ingest_date",
 "dq_totals": f"SELECT severity, passed, count(*) AS checks FROM {C}.ops.dq_results GROUP BY 1,2 ORDER BY 1,2",
}
out = {}
for key, sql in Q.items():
    r = execute(sql)
    cols = [c["name"] for c in r["manifest"]["schema"]["columns"]]
    out[key] = {"cols": cols, "rows": r.get("result", {}).get("data_array") or []}
    print(f"{key:<14} {len(out[key]['rows'])} rows")
(ROOT / "docs/code-guides/sample_data.json").write_text(json.dumps(out, indent=1))
