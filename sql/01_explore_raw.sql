-- =====================================================================
-- 01_explore_raw.sql  (Session 1)
-- Run in Athena after the crawler has created the ecom_raw tables.
-- Goal: find the data problems that the Glue jobs must fix.
-- =====================================================================

-- 1. Look at the data
SELECT * FROM ecom_raw.orders LIMIT 10;
SELECT * FROM ecom_raw.customers LIMIT 10;
SELECT * FROM ecom_raw.products LIMIT 10;

-- 2. Rows per day (ingest_date is a partition column added by the crawler)
SELECT ingest_date, count(*) AS rows_received
FROM ecom_raw.orders
GROUP BY ingest_date
ORDER BY ingest_date;

-- 3. Problem: duplicate order_ids (exact duplicates + status updates)
SELECT order_id, count(*) AS copies
FROM ecom_raw.orders
GROUP BY order_id
HAVING count(*) > 1
ORDER BY copies DESC
LIMIT 20;

-- 4. Problem: invalid records
SELECT
    sum(CASE WHEN order_id IS NULL THEN 1 ELSE 0 END)     AS missing_order_id,
    sum(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END)  AS missing_customer_id,
    sum(CASE WHEN quantity <= 0 THEN 1 ELSE 0 END)        AS bad_quantity,
    sum(CASE WHEN order_status NOT IN ('PENDING','SHIPPED','COMPLETED','CANCELLED')
             THEN 1 ELSE 0 END)                           AS bad_status
FROM ecom_raw.orders;

-- 5. Problem: late-arriving orders (placed on an earlier day than the file)
SELECT ingest_date,
       substr(order_timestamp, 1, 10) AS order_day,
       count(*) AS orders
FROM ecom_raw.orders
GROUP BY 1, 2
ORDER BY 1, 2;

-- 6. Problem: messy emails (spaces, upper case)
SELECT customer_id, email
FROM ecom_raw.customers
WHERE email <> lower(trim(email));

-- 7. Customers who moved city between files (this is what SCD Type 2 will track)
SELECT a.customer_id, a.city AS city_before, b.city AS city_after
FROM ecom_raw.customers a
JOIN ecom_raw.customers b
  ON a.customer_id = b.customer_id
 AND a.ingest_date = '2026-12-01'
 AND b.ingest_date = '2026-12-03'
WHERE a.city <> b.city;
