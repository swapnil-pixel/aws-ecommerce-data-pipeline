-- =====================================================================
-- 02_processed_tables.sql  (Session 2)
-- Tables over the Parquet files written by Glue job 1.
-- Partition projection: Athena works out the partitions from the
-- ingest_date pattern, so we never run MSCK REPAIR or a crawler here.
--
-- BEFORE RUNNING: replace every YOUR_BUCKET_NAME with your bucket name
-- (Athena editor: Ctrl+H / Cmd+Option+F find and replace).
-- Run ONE statement at a time.
-- =====================================================================

CREATE EXTERNAL TABLE IF NOT EXISTS ecom_processed.orders (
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
    processed_at     timestamp
)
PARTITIONED BY (ingest_date string)
STORED AS PARQUET
LOCATION 's3://YOUR_BUCKET_NAME/processed/orders/'
TBLPROPERTIES (
    'projection.enabled'            = 'true',
    'projection.ingest_date.type'   = 'date',
    'projection.ingest_date.format' = 'yyyy-MM-dd',
    'projection.ingest_date.range'  = '2026-11-01,NOW',
    'projection.ingest_date.interval' = '1',
    'projection.ingest_date.interval.unit' = 'DAYS',
    'storage.location.template'     = 's3://YOUR_BUCKET_NAME/processed/orders/ingest_date=${ingest_date}/'
);

CREATE EXTERNAL TABLE IF NOT EXISTS ecom_processed.customers (
    customer_id  string,
    first_name   string,
    last_name    string,
    email        string,
    phone        string,
    city         string,
    state        string,
    country      string,
    signup_date  date,
    updated_at   timestamp
)
PARTITIONED BY (ingest_date string)
STORED AS PARQUET
LOCATION 's3://YOUR_BUCKET_NAME/processed/customers/'
TBLPROPERTIES (
    'projection.enabled'            = 'true',
    'projection.ingest_date.type'   = 'date',
    'projection.ingest_date.format' = 'yyyy-MM-dd',
    'projection.ingest_date.range'  = '2026-11-01,NOW',
    'projection.ingest_date.interval' = '1',
    'projection.ingest_date.interval.unit' = 'DAYS',
    'storage.location.template'     = 's3://YOUR_BUCKET_NAME/processed/customers/ingest_date=${ingest_date}/'
);

CREATE EXTERNAL TABLE IF NOT EXISTS ecom_processed.products (
    product_id    string,
    product_name  string,
    category      string,
    brand         string,
    unit_price    decimal(10,2),
    is_active     boolean,
    updated_at    timestamp
)
PARTITIONED BY (ingest_date string)
STORED AS PARQUET
LOCATION 's3://YOUR_BUCKET_NAME/processed/products/'
TBLPROPERTIES (
    'projection.enabled'            = 'true',
    'projection.ingest_date.type'   = 'date',
    'projection.ingest_date.format' = 'yyyy-MM-dd',
    'projection.ingest_date.range'  = '2026-11-01,NOW',
    'projection.ingest_date.interval' = '1',
    'projection.ingest_date.interval.unit' = 'DAYS',
    'storage.location.template'     = 's3://YOUR_BUCKET_NAME/processed/products/ingest_date=${ingest_date}/'
);

CREATE EXTERNAL TABLE IF NOT EXISTS ecom_processed.rejected_orders (
    order_id         string,
    customer_id      string,
    product_id       string,
    quantity         int,
    unit_price       decimal(10,2),
    discount_amount  decimal(10,2),
    order_status     string,
    payment_method   string,
    updated_at       timestamp,
    order_ts         timestamp,
    reject_reason    string,
    rejected_at      timestamp
)
PARTITIONED BY (ingest_date string)
STORED AS PARQUET
LOCATION 's3://YOUR_BUCKET_NAME/processed/_rejected/orders/'
TBLPROPERTIES (
    'projection.enabled'            = 'true',
    'projection.ingest_date.type'   = 'date',
    'projection.ingest_date.format' = 'yyyy-MM-dd',
    'projection.ingest_date.range'  = '2026-11-01,NOW',
    'projection.ingest_date.interval' = '1',
    'projection.ingest_date.interval.unit' = 'DAYS',
    'storage.location.template'     = 's3://YOUR_BUCKET_NAME/processed/_rejected/orders/ingest_date=${ingest_date}/'
);

-- ---------- Checks after Glue job 1 ----------
SELECT ingest_date, count(*) AS valid_orders FROM ecom_processed.orders GROUP BY 1 ORDER BY 1;

SELECT ingest_date, reject_reason, count(*) AS rejected
FROM ecom_processed.rejected_orders GROUP BY 1, 2 ORDER BY 1, 2;

-- Must return 0 rows: no duplicate order_id inside one day
SELECT ingest_date, order_id, count(*) FROM ecom_processed.orders
GROUP BY 1, 2 HAVING count(*) > 1;
