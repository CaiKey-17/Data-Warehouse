CREATE TABLE IF NOT EXISTS dim_customer (
  customer_sk SERIAL PRIMARY KEY,
  customer_id BIGINT UNIQUE,
  name TEXT,
  email TEXT,
  load_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS dim_product (
  product_sk SERIAL PRIMARY KEY,
  product_id BIGINT UNIQUE,
  sku TEXT,
  name TEXT,
  price NUMERIC(12,2),
  load_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS dim_date (
  date_sk SERIAL PRIMARY KEY,
  dt DATE UNIQUE,
  year INT,
  month INT,
  day INT
);

CREATE TABLE IF NOT EXISTS fact_sales (
  sales_sk SERIAL PRIMARY KEY,
  order_id BIGINT,
  customer_sk INT,
  product_sk INT,
  quantity INT,
  price NUMERIC(12,2),
  total_amount NUMERIC(12,2),
  order_ts TIMESTAMP,
  load_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS fact_orders_raw (
  id BIGINT,
  customer_id BIGINT,
  total_amount NUMERIC(12,2),
  status TEXT,
  created_at TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_fact_sales_order_ts ON fact_sales(order_ts);
