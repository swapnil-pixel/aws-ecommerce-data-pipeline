-- =====================================================================
-- 05_iceberg_features.sql  (Session 2)
-- What Iceberg gives us that plain Parquet does not.
-- =====================================================================

-- ---------- SCD Type 2: a customer's full history ----------
-- Customers with more than one version (they moved city)
SELECT customer_id, count(*) AS versions
FROM ecom_curated.dim_customers
GROUP BY customer_id
HAVING count(*) > 1
ORDER BY versions DESC;

-- Pick one customer_id from above and see the history
SELECT customer_id, city, effective_from, effective_to, is_current
FROM ecom_curated.dim_customers
WHERE customer_id = 'C00002'          -- change to an id from the query above
ORDER BY effective_from;

-- ---------- Upsert proof: one row per order ----------
-- Must return 0 rows
SELECT order_id, count(*) FROM ecom_curated.fact_orders
GROUP BY order_id HAVING count(*) > 1;

-- ---------- Snapshots and history ----------
-- Every MERGE / write creates a new snapshot
SELECT * FROM "ecom_curated"."fact_orders$snapshots" ORDER BY committed_at;
SELECT * FROM "ecom_curated"."fact_orders$history";
SELECT * FROM "ecom_curated"."fact_orders$files" LIMIT 20;
SELECT * FROM "ecom_curated"."fact_orders$partitions";

-- ---------- Time travel ----------
-- Row count now vs. at an earlier snapshot.
-- Copy a snapshot_id from the $snapshots query above.
SELECT count(*) FROM ecom_curated.fact_orders;
SELECT count(*) FROM ecom_curated.fact_orders FOR VERSION AS OF 1234567890123456789;  -- your snapshot_id

-- Or by time (use a committed_at value from $snapshots, in UTC)
SELECT count(*) FROM ecom_curated.fact_orders
FOR TIMESTAMP AS OF TIMESTAMP '2026-12-12 10:00:00 UTC';

-- See an order's status before and after an update
SELECT order_id, order_status, updated_at FROM ecom_curated.fact_orders
WHERE order_id = 'ORD-20261201-00010';   -- try a few ids

-- ---------- Schema evolution (no data rewrite) ----------
ALTER TABLE ecom_curated.fact_orders ADD COLUMNS (sales_channel string);
DESCRIBE ecom_curated.fact_orders;
-- Old rows show NULL for the new column
SELECT order_id, sales_channel FROM ecom_curated.fact_orders LIMIT 5;
-- Undo it (Glue job 2 does not write this column):
ALTER TABLE ecom_curated.fact_orders DROP COLUMN sales_channel;

-- ---------- Table maintenance (run weekly in real projects) ----------
-- Compact small files into bigger ones
OPTIMIZE ecom_curated.fact_orders REWRITE DATA USING BIN_PACK;
-- Remove old snapshots and unreferenced files (per table retention settings)
VACUUM ecom_curated.fact_orders;
