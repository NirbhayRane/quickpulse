USE WAREHOUSE quickpulse_wh;
USE SCHEMA quickpulse.gold;

ALTER TABLE fact_orders ADD COLUMN IF NOT EXISTS order_status STRING;
ALTER TABLE fact_orders ADD COLUMN IF NOT EXISTS source STRING;
ALTER TABLE fact_order_items ADD COLUMN IF NOT EXISTS source STRING;
ALTER TABLE fact_feedback ADD COLUMN IF NOT EXISTS source STRING;
ALTER TABLE dim_delivery_partner ADD COLUMN IF NOT EXISTS partner_status STRING;

UPDATE fact_orders SET source = 'historical', order_status = 'Delivered' WHERE source IS NULL;
UPDATE fact_order_items SET source = 'historical' WHERE source IS NULL;
UPDATE fact_feedback SET source = 'historical' WHERE source IS NULL;
UPDATE dim_delivery_partner SET partner_status = 'Active' WHERE partner_status IS NULL;

CREATE TABLE IF NOT EXISTS fact_order_events (
  order_id INTEGER,
  previous_status STRING,
  order_status STRING,
  change_time TIMESTAMP_NTZ,
  binlog_file STRING,
  binlog_pos INTEGER,
  binlog_row INTEGER
);

CREATE TABLE IF NOT EXISTS fact_stock (
  store_id INTEGER,
  product_id INTEGER,
  quantity INTEGER,
  updated_time TIMESTAMP_NTZ
);
