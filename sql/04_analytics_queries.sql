-- =====================================================================
-- 04_analytics_queries.sql  (Session 2 and 3)
-- Business questions answered from the curated Iceberg star schema.
-- =====================================================================

-- 1. Daily revenue trend
SELECT order_date,
       sum(total_orders)  AS orders,
       sum(gross_revenue) AS revenue
FROM ecom_curated.agg_daily_sales
GROUP BY order_date
ORDER BY order_date;

-- 2. Revenue by category
SELECT category, sum(gross_revenue) AS revenue, sum(total_units) AS units
FROM ecom_curated.agg_daily_sales
GROUP BY category
ORDER BY revenue DESC;

-- 3. Top 10 products by revenue (fact + product dimension)
SELECT p.product_name, p.category,
       count(*)            AS orders,
       sum(f.total_amount) AS revenue
FROM ecom_curated.fact_orders f
JOIN ecom_curated.dim_products p ON f.product_id = p.product_id
WHERE f.order_status <> 'CANCELLED'
GROUP BY p.product_name, p.category
ORDER BY revenue DESC
LIMIT 10;

-- 4. Revenue by city, using the city the customer lived in WHEN they ordered
--    (point-in-time join on the SCD Type 2 dimension)
SELECT c.city,
       count(*)            AS orders,
       sum(f.total_amount) AS revenue
FROM ecom_curated.fact_orders f
JOIN ecom_curated.dim_customers c
  ON f.customer_id = c.customer_id
 AND f.order_ts >= c.effective_from
 AND f.order_ts <  c.effective_to
WHERE f.order_status <> 'CANCELLED'
GROUP BY c.city
ORDER BY revenue DESC;

-- 5. Payment method mix
SELECT payment_method,
       count(*) AS orders,
       round(100.0 * count(*) / sum(count(*)) OVER (), 1) AS pct_of_orders
FROM ecom_curated.fact_orders
GROUP BY payment_method
ORDER BY orders DESC;

-- 6. Top customers (current profile)
SELECT c.customer_id, c.first_name, c.last_name, c.city,
       count(*) AS orders, sum(f.total_amount) AS lifetime_value
FROM ecom_curated.fact_orders f
JOIN ecom_curated.dim_customers c
  ON f.customer_id = c.customer_id AND c.is_current = true
WHERE f.order_status <> 'CANCELLED'
GROUP BY 1, 2, 3, 4
ORDER BY lifetime_value DESC
LIMIT 10;

-- 7. Order status funnel
SELECT order_status, count(*) AS orders
FROM ecom_curated.fact_orders
GROUP BY order_status
ORDER BY orders DESC;
