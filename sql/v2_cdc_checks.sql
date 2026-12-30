-- ============================================================================
-- v2: prove that CDC and SCD2 on dim_customer are correct for one day.
-- Queries 0, 1 and 7: change the dates (the day to check, and the day before it).
-- Queries 2-6 check the whole table as it is now. Run each query in the Databricks SQL editor. Every query should return
-- what its comment says. Catalog: ecom_dev.
-- ============================================================================

-- 0. What CDC decided today (I = new, U = changed, D = deleted, F = placeholder filled)
SELECT op, count(DISTINCT business_key) AS customers
FROM ecom_dev.ops.cdc_changes
WHERE dimension = 'dim_customer' AND ingest_date = DATE'2026-12-11'
GROUP BY op ORDER BY op;

-- 1. INDEPENDENT RECOUNT. Compare yesterday's file with today's file directly (no gold,
--    no CDC code), then compare that answer with what CDC logged.
--    Expected: every row has matches = true.
WITH prev AS (SELECT customer_id, record_hash FROM ecom_dev.silver.customers_snapshot WHERE ingest_date = DATE'2026-12-10'),
     cur  AS (SELECT customer_id, record_hash FROM ecom_dev.silver.customers_snapshot WHERE ingest_date = DATE'2026-12-11'),
     expected AS (
       SELECT coalesce(c.customer_id, p.customer_id) AS customer_id,
              CASE WHEN p.customer_id IS NULL THEN 'new in file'          -- CDC says I (or F if it was a placeholder)
                   WHEN c.customer_id IS NULL THEN 'missing from file'    -- CDC says D
                   WHEN p.record_hash <> c.record_hash THEN 'changed'     -- CDC says U
              END AS what_happened
       FROM cur c FULL OUTER JOIN prev p ON c.customer_id = p.customer_id),
     logged AS (
       SELECT DISTINCT business_key AS customer_id, op FROM ecom_dev.ops.cdc_changes   -- DISTINCT: a failed and re-run day logs twice
       WHERE dimension = 'dim_customer' AND ingest_date = DATE'2026-12-11')
SELECT e.customer_id, e.what_happened, l.op,
       (e.what_happened = 'new in file' AND l.op IN ('I', 'F'))
    OR (e.what_happened = 'missing from file' AND l.op = 'D')
    OR (e.what_happened = 'changed' AND l.op = 'U') AS matches
FROM expected e FULL OUTER JOIN logged l ON e.customer_id = l.customer_id
WHERE e.what_happened IS NOT NULL OR l.op IS NOT NULL
ORDER BY matches, e.customer_id;

-- 2. Gold's CURRENT row of every customer in the LATEST file has that file's values.
--    (Uses the last day loaded, because gold's current rows always show the latest day.)
--    Expected: 0 rows.
SELECT s.customer_id, s.city AS city_in_file, d.city AS city_in_gold,
       s.loyalty_tier AS tier_in_file, d.loyalty_tier AS tier_in_gold
FROM ecom_dev.silver.customers_snapshot s
LEFT JOIN ecom_dev.gold.dim_customer d ON d.customer_id = s.customer_id AND d.is_current
WHERE s.ingest_date = (SELECT max(ingest_date) FROM ecom_dev.ops.dim_loads)
  AND (d.customer_id IS NULL OR d.record_hash <> s.record_hash OR d.type1_hash <> s.type1_hash);

-- 3. Customers missing from the LATEST file are soft-deleted in gold (current, is_deleted = true).
--    Expected: 0 rows.
SELECT d.customer_id, d.is_deleted
FROM ecom_dev.gold.dim_customer d
LEFT ANTI JOIN (SELECT customer_id FROM ecom_dev.silver.customers_snapshot
                WHERE ingest_date = (SELECT max(ingest_date) FROM ecom_dev.ops.dim_loads)) s
  ON d.customer_id = s.customer_id
WHERE d.is_current AND NOT d.is_inferred AND NOT d.is_deleted;

-- 4. Versions = 1 + number of U changes ever logged for the customer.
--    Expected: 0 rows.
WITH versions AS (SELECT customer_id, count(*) AS versions, max(version) AS max_version
                  FROM ecom_dev.gold.dim_customer GROUP BY customer_id),
     updates AS (SELECT business_key AS customer_id, count(DISTINCT ingest_date) AS updates
                 FROM ecom_dev.ops.cdc_changes WHERE dimension = 'dim_customer' AND op = 'U'
                 GROUP BY business_key)
SELECT v.*, coalesce(u.updates, 0) AS updates
FROM versions v LEFT JOIN updates u ON v.customer_id = u.customer_id
WHERE v.versions <> 1 + coalesce(u.updates, 0) OR v.max_version <> v.versions;

-- 5. SCD2 shape: exactly one current row per customer, and each version ends where the
--    next one starts. Expected: 0 rows.
SELECT customer_id, version, effective_from, effective_to, next_from, is_current
FROM (SELECT *, lead(effective_from) OVER (PARTITION BY customer_id ORDER BY effective_from) AS next_from,
             sum(CASE WHEN is_current THEN 1 ELSE 0 END) OVER (PARTITION BY customer_id) AS current_rows
      FROM ecom_dev.gold.dim_customer)
WHERE current_rows <> 1
   OR (next_from IS NOT NULL AND effective_to <> next_from)
   OR (next_from IS NULL AND NOT is_current);

-- 6. Point in time: every order line points to the version valid when the order was placed.
--    Expected: 0 rows.
SELECT f.order_id, f.line_no, f.order_ts, d.effective_from, d.effective_to
FROM ecom_dev.gold.fact_order_item f
JOIN ecom_dev.gold.dim_customer d ON f.customer_sk = d.customer_sk
WHERE NOT (f.order_ts >= d.effective_from AND f.order_ts < d.effective_to)
   OR f.customer_id <> d.customer_id;

-- 7. See the history of the customers that changed today (pick any id from query 0).
SELECT customer_id, version, city, loyalty_tier, phone, effective_from, effective_to, is_current, is_deleted, is_inferred
FROM ecom_dev.gold.dim_customer
WHERE customer_id IN (SELECT business_key FROM ecom_dev.ops.cdc_changes
                      WHERE dimension = 'dim_customer' AND ingest_date = DATE'2026-12-11')
ORDER BY customer_id, version;
