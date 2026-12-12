-- =====================================================================
-- 03_curated_iceberg_tables.sql  (Session 2)
-- Creates the curated Apache Iceberg tables. Glue job 2 loads them.
--
-- 'table_type' = 'ICEBERG' is what makes Athena create an Iceberg table:
-- data files are Parquet, and Iceberg metadata (snapshots, manifests)
-- is stored next to them under the table LOCATION.
--
-- BEFORE RUNNING: replace every YOUR_BUCKET_NAME with your bucket name.
-- Run ONE statement at a time.
-- =====================================================================

-- Fact table: one row per order, upserted with MERGE
CREATE TABLE IF NOT EXISTS ecom_curated.fact_orders (
    order_id         string,
    customer_id      string,
    product_id       string,
    order_ts         timestamp,
    order_date       date,
    quantity         int,
    unit_price       decimal(10,2),
    discount_amount  decimal(10,2),
    total_amount     decimal(12,2),
    order_status     string,
    payment_method   string,
    updated_at       timestamp,
    ingest_date      date,
    loaded_at        timestamp
)
PARTITIONED BY (order_date)
LOCATION 's3://YOUR_BUCKET_NAME/curated/fact_orders/'
TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'parquet', 'write_compression' = 'snappy');

-- Customer dimension: SCD Type 2 (full history of address changes)
CREATE TABLE IF NOT EXISTS ecom_curated.dim_customers (
    customer_id     string,
    first_name      string,
    last_name       string,
    email           string,
    phone           string,
    city            string,
    state           string,
    country         string,
    signup_date     date,
    effective_from  timestamp,
    effective_to    timestamp,
    is_current      boolean,
    record_hash     string,
    last_loaded_at  timestamp
)
LOCATION 's3://YOUR_BUCKET_NAME/curated/dim_customers/'
TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'parquet', 'write_compression' = 'snappy');

-- Product dimension: SCD Type 1 (latest values only)
CREATE TABLE IF NOT EXISTS ecom_curated.dim_products (
    product_id      string,
    product_name    string,
    category        string,
    brand           string,
    unit_price      decimal(10,2),
    is_active       boolean,
    updated_at      timestamp,
    record_hash     string,
    last_loaded_at  timestamp
)
LOCATION 's3://YOUR_BUCKET_NAME/curated/dim_products/'
TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'parquet', 'write_compression' = 'snappy');

-- Aggregate: daily sales per category, rebuilt per order_date
CREATE TABLE IF NOT EXISTS ecom_curated.agg_daily_sales (
    order_date        date,
    category          string,
    total_orders      bigint,
    total_units       bigint,
    gross_revenue     decimal(14,2),
    unique_customers  bigint,
    last_loaded_at    timestamp
)
PARTITIONED BY (order_date)
LOCATION 's3://YOUR_BUCKET_NAME/curated/agg_daily_sales/'
TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'parquet', 'write_compression' = 'snappy');

-- Check: all four tables exist
SHOW TABLES IN ecom_curated;
