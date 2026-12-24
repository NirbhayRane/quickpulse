CREATE OR REPLACE FILE FORMAT quickpulse.gold.parquet_ff TYPE = PARQUET USE_LOGICAL_TYPE = TRUE;

USE WAREHOUSE quickpulse_wh;
USE SCHEMA quickpulse.gold;

CREATE OR REPLACE TABLE dim_customer (
  customer_id INTEGER,
  customer_name STRING,
  email STRING,
  phone STRING,
  phone_missing BOOLEAN,
  area STRING,
  pincode INTEGER,
  city STRING,
  registration_date DATE,
  customer_segment STRING
);
COPY INTO dim_customer
  FROM @staging_stage/dimensions/dim_customer/
  FILE_FORMAT = (FORMAT_NAME = 'parquet_ff')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*[.]parquet'
  ON_ERROR = ABORT_STATEMENT;

CREATE OR REPLACE TABLE dim_product (
  product_id INTEGER,
  product_name STRING,
  category STRING,
  brand STRING,
  price NUMBER(10,2),
  mrp NUMBER(10,2),
  margin_percentage NUMBER(6,2)
);
COPY INTO dim_product
  FROM @staging_stage/dimensions/dim_product/
  FILE_FORMAT = (FORMAT_NAME = 'parquet_ff')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*[.]parquet'
  ON_ERROR = ABORT_STATEMENT;

CREATE OR REPLACE TABLE dim_store (
  store_id INTEGER,
  city STRING
);
COPY INTO dim_store
  FROM @staging_stage/dimensions/dim_store/
  FILE_FORMAT = (FORMAT_NAME = 'parquet_ff')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*[.]parquet'
  ON_ERROR = ABORT_STATEMENT;

CREATE OR REPLACE TABLE dim_delivery_partner (
  delivery_partner_id INTEGER,
  store_id INTEGER
);
COPY INTO dim_delivery_partner
  FROM @staging_stage/dimensions/dim_delivery_partner/
  FILE_FORMAT = (FORMAT_NAME = 'parquet_ff')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*[.]parquet'
  ON_ERROR = ABORT_STATEMENT;

CREATE OR REPLACE TABLE dim_date (
  date DATE,
  year INTEGER,
  month INTEGER,
  day INTEGER,
  day_name STRING
);
COPY INTO dim_date
  FROM @staging_stage/dimensions/dim_date/
  FILE_FORMAT = (FORMAT_NAME = 'parquet_ff')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*[.]parquet'
  ON_ERROR = ABORT_STATEMENT;

CREATE OR REPLACE TABLE fact_orders (
  order_id INTEGER,
  customer_id INTEGER,
  store_id INTEGER,
  delivery_partner_id INTEGER,
  order_date_key DATE,
  order_date TIMESTAMP_NTZ,
  promised_delivery_time TIMESTAMP_NTZ,
  actual_delivery_time TIMESTAMP_NTZ,
  delivery_status STRING,
  payment_method STRING,
  order_total NUMBER(12,2),
  delivery_time_minutes INTEGER,
  distance_km NUMBER(8,2),
  reasons_if_delayed STRING
);
COPY INTO fact_orders
  FROM @staging_stage/fact/fact_orders/
  FILE_FORMAT = (FORMAT_NAME = 'parquet_ff')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*[.]parquet'
  ON_ERROR = ABORT_STATEMENT;

CREATE OR REPLACE TABLE fact_order_items (
  order_id INTEGER,
  product_id INTEGER,
  quantity INTEGER,
  unit_price NUMBER(10,2),
  line_total NUMBER(12,2),
  order_date_key DATE,
  store_id INTEGER
);
COPY INTO fact_order_items
  FROM @staging_stage/fact/fact_order_items/
  FILE_FORMAT = (FORMAT_NAME = 'parquet_ff')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*[.]parquet'
  ON_ERROR = ABORT_STATEMENT;

CREATE OR REPLACE TABLE fact_feedback (
  feedback_id INTEGER,
  order_id INTEGER,
  customer_id INTEGER,
  rating INTEGER,
  feedback_category STRING,
  sentiment STRING,
  feedback_date DATE
);
COPY INTO fact_feedback
  FROM @staging_stage/fact/fact_feedback/
  FILE_FORMAT = (FORMAT_NAME = 'parquet_ff')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*[.]parquet'
  ON_ERROR = ABORT_STATEMENT;

CREATE OR REPLACE TABLE fact_inventory (
  product_id INTEGER,
  date DATE,
  stock_received INTEGER,
  damaged_stock INTEGER,
  damaged_stock_missing BOOLEAN
);
COPY INTO fact_inventory
  FROM @staging_stage/fact/fact_inventory/
  FILE_FORMAT = (FORMAT_NAME = 'parquet_ff')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*[.]parquet'
  ON_ERROR = ABORT_STATEMENT;

CREATE OR REPLACE TABLE fact_inventory_monthly (
  product_id INTEGER,
  date DATE,
  stock_received INTEGER,
  damaged_stock INTEGER
);
COPY INTO fact_inventory_monthly
  FROM @staging_stage/fact/fact_inventory_monthly/
  FILE_FORMAT = (FORMAT_NAME = 'parquet_ff')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*[.]parquet'
  ON_ERROR = ABORT_STATEMENT;

CREATE OR REPLACE TABLE fact_marketing (
  campaign_id INTEGER,
  campaign_name STRING,
  date DATE,
  target_audience STRING,
  channel STRING,
  impressions INTEGER,
  clicks INTEGER,
  conversions INTEGER,
  spend NUMBER(12,2),
  revenue_generated NUMBER(14,2),
  roas NUMBER(10,2)
);
COPY INTO fact_marketing
  FROM @staging_stage/fact/fact_marketing/
  FILE_FORMAT = (FORMAT_NAME = 'parquet_ff')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*[.]parquet'
  ON_ERROR = ABORT_STATEMENT;
