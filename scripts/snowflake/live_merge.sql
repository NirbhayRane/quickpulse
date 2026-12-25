USE WAREHOUSE quickpulse_wh;
USE SCHEMA quickpulse.gold;

CREATE OR REPLACE TEMPORARY TABLE stg_dim_customer LIKE dim_customer;
COPY INTO stg_dim_customer
  FROM @staging_stage/streaming/dimensions/dim_customer/
  FILE_FORMAT = (FORMAT_NAME = 'parquet_ff')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*[.]parquet'
  ON_ERROR = ABORT_STATEMENT;
MERGE INTO dim_customer t USING stg_dim_customer s
  ON t.customer_id = s.customer_id
  WHEN MATCHED THEN UPDATE ALL BY NAME
  WHEN NOT MATCHED THEN INSERT ALL BY NAME;

CREATE OR REPLACE TEMPORARY TABLE stg_dim_product LIKE dim_product;
COPY INTO stg_dim_product
  FROM @staging_stage/streaming/dimensions/dim_product/
  FILE_FORMAT = (FORMAT_NAME = 'parquet_ff')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*[.]parquet'
  ON_ERROR = ABORT_STATEMENT;
MERGE INTO dim_product t USING stg_dim_product s
  ON t.product_id = s.product_id
  WHEN MATCHED THEN UPDATE ALL BY NAME
  WHEN NOT MATCHED THEN INSERT ALL BY NAME;

CREATE OR REPLACE TEMPORARY TABLE stg_dim_delivery_partner LIKE dim_delivery_partner;
COPY INTO stg_dim_delivery_partner
  FROM @staging_stage/streaming/dimensions/dim_delivery_partner/
  FILE_FORMAT = (FORMAT_NAME = 'parquet_ff')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*[.]parquet'
  ON_ERROR = ABORT_STATEMENT;
MERGE INTO dim_delivery_partner t USING stg_dim_delivery_partner s
  ON t.delivery_partner_id = s.delivery_partner_id
  WHEN MATCHED THEN UPDATE ALL BY NAME
  WHEN NOT MATCHED THEN INSERT ALL BY NAME;

CREATE OR REPLACE TEMPORARY TABLE stg_dim_date LIKE dim_date;
COPY INTO stg_dim_date
  FROM @staging_stage/streaming/dimensions/dim_date/
  FILE_FORMAT = (FORMAT_NAME = 'parquet_ff')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*[.]parquet'
  ON_ERROR = ABORT_STATEMENT;
MERGE INTO dim_date t USING stg_dim_date s
  ON t.date = s.date
  WHEN MATCHED THEN UPDATE ALL BY NAME
  WHEN NOT MATCHED THEN INSERT ALL BY NAME;

CREATE OR REPLACE TEMPORARY TABLE stg_fact_orders LIKE fact_orders;
COPY INTO stg_fact_orders
  FROM @staging_stage/streaming/fact/fact_orders/
  FILE_FORMAT = (FORMAT_NAME = 'parquet_ff')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*[.]parquet'
  ON_ERROR = ABORT_STATEMENT;
MERGE INTO fact_orders t USING stg_fact_orders s
  ON t.order_id = s.order_id
  WHEN MATCHED THEN UPDATE ALL BY NAME
  WHEN NOT MATCHED THEN INSERT ALL BY NAME;

CREATE OR REPLACE TEMPORARY TABLE stg_fact_order_items LIKE fact_order_items;
COPY INTO stg_fact_order_items
  FROM @staging_stage/streaming/fact/fact_order_items/
  FILE_FORMAT = (FORMAT_NAME = 'parquet_ff')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*[.]parquet'
  ON_ERROR = ABORT_STATEMENT;
MERGE INTO fact_order_items t USING stg_fact_order_items s
  ON t.order_id = s.order_id AND t.product_id = s.product_id
  WHEN MATCHED THEN UPDATE ALL BY NAME
  WHEN NOT MATCHED THEN INSERT ALL BY NAME;

CREATE OR REPLACE TEMPORARY TABLE stg_fact_feedback LIKE fact_feedback;
COPY INTO stg_fact_feedback
  FROM @staging_stage/streaming/fact/fact_feedback/
  FILE_FORMAT = (FORMAT_NAME = 'parquet_ff')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*[.]parquet'
  ON_ERROR = ABORT_STATEMENT;
MERGE INTO fact_feedback t USING stg_fact_feedback s
  ON t.feedback_id = s.feedback_id
  WHEN MATCHED THEN UPDATE ALL BY NAME
  WHEN NOT MATCHED THEN INSERT ALL BY NAME;

CREATE OR REPLACE TEMPORARY TABLE stg_fact_inventory LIKE fact_inventory;
COPY INTO stg_fact_inventory
  FROM @staging_stage/streaming/fact/fact_inventory/
  FILE_FORMAT = (FORMAT_NAME = 'parquet_ff')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*[.]parquet'
  ON_ERROR = ABORT_STATEMENT;
MERGE INTO fact_inventory t USING stg_fact_inventory s
  ON t.product_id = s.product_id AND t.date = s.date
  WHEN MATCHED THEN UPDATE ALL BY NAME
  WHEN NOT MATCHED THEN INSERT ALL BY NAME;

CREATE OR REPLACE TEMPORARY TABLE stg_fact_inventory_monthly LIKE fact_inventory_monthly;
COPY INTO stg_fact_inventory_monthly
  FROM @staging_stage/streaming/fact/fact_inventory_monthly/
  FILE_FORMAT = (FORMAT_NAME = 'parquet_ff')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*[.]parquet'
  ON_ERROR = ABORT_STATEMENT;
MERGE INTO fact_inventory_monthly t USING stg_fact_inventory_monthly s
  ON t.product_id = s.product_id AND t.date = s.date
  WHEN MATCHED THEN UPDATE ALL BY NAME
  WHEN NOT MATCHED THEN INSERT ALL BY NAME;

CREATE OR REPLACE TEMPORARY TABLE stg_fact_marketing LIKE fact_marketing;
COPY INTO stg_fact_marketing
  FROM @staging_stage/streaming/fact/fact_marketing/
  FILE_FORMAT = (FORMAT_NAME = 'parquet_ff')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*[.]parquet'
  ON_ERROR = ABORT_STATEMENT;
MERGE INTO fact_marketing t USING stg_fact_marketing s
  ON t.campaign_id = s.campaign_id
  WHEN MATCHED THEN UPDATE ALL BY NAME
  WHEN NOT MATCHED THEN INSERT ALL BY NAME;

CREATE OR REPLACE TEMPORARY TABLE stg_fact_order_events LIKE fact_order_events;
COPY INTO stg_fact_order_events
  FROM @staging_stage/streaming/fact/fact_order_events/
  FILE_FORMAT = (FORMAT_NAME = 'parquet_ff')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*[.]parquet'
  ON_ERROR = ABORT_STATEMENT;
MERGE INTO fact_order_events t USING stg_fact_order_events s
  ON t.binlog_file = s.binlog_file AND t.binlog_pos = s.binlog_pos AND t.binlog_row = s.binlog_row
  WHEN MATCHED THEN UPDATE ALL BY NAME
  WHEN NOT MATCHED THEN INSERT ALL BY NAME;

CREATE OR REPLACE TEMPORARY TABLE stg_fact_stock LIKE fact_stock;
COPY INTO stg_fact_stock
  FROM @staging_stage/streaming/fact/fact_stock/
  FILE_FORMAT = (FORMAT_NAME = 'parquet_ff')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  PATTERN = '.*[.]parquet'
  ON_ERROR = ABORT_STATEMENT;
MERGE INTO fact_stock t USING stg_fact_stock s
  ON t.store_id = s.store_id AND t.product_id = s.product_id
  WHEN MATCHED THEN UPDATE ALL BY NAME
  WHEN NOT MATCHED THEN INSERT ALL BY NAME;
