USE WAREHOUSE quickpulse_wh;
USE SCHEMA quickpulse.gold;

CREATE OR REPLACE VIEW warning_delivery_delay AS
WITH history AS (
  SELECT s.city, AVG(IFF(o.delivery_status = 'On Time', 1, 0)) AS usual_rate
  FROM fact_orders o
  JOIN dim_store s ON o.store_id = s.store_id
  WHERE o.source = 'historical'
  GROUP BY s.city
),
recent AS (
  SELECT s.city, o.delivery_status, o.reasons_if_delayed, o.distance_km
  FROM fact_orders o
  JOIN dim_store s ON o.store_id = s.store_id
  WHERE o.source = 'live' AND o.order_status = 'Delivered'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY s.city ORDER BY o.order_date DESC) <= 100
),
live AS (
  SELECT city, COUNT(*) AS orders, AVG(IFF(delivery_status = 'On Time', 1, 0)) AS recent_rate,
         MODE(reasons_if_delayed) AS main_reason, ROUND(AVG(distance_km), 2) AS avg_distance_km
  FROM recent
  GROUP BY city
)
SELECT l.city,
       IFF(h.usual_rate - l.recent_rate >= 0.25, 'Critical', 'Warning') AS severity,
       ROUND(h.usual_rate * 100, 1) AS usual_on_time_pct,
       ROUND(l.recent_rate * 100, 1) AS recent_on_time_pct,
       l.orders, l.main_reason, l.avg_distance_km
FROM live l
JOIN history h ON l.city = h.city
WHERE l.orders >= 30 AND h.usual_rate - l.recent_rate >= 0.15;

CREATE OR REPLACE VIEW warning_stockout AS
WITH sold AS (
  SELECT store_id, product_id, SUM(quantity) AS units_sold
  FROM fact_order_items
  WHERE source = 'live'
  GROUP BY store_id, product_id
)
SELECT s.city, t.store_id, t.product_id, p.product_name,
       IFF(t.quantity <= 0, 'Critical', 'Warning') AS severity,
       t.quantity AS units_left, COALESCE(x.units_sold, 0) AS live_units_sold, t.updated_time
FROM fact_stock t
JOIN dim_store s ON t.store_id = s.store_id
JOIN dim_product p ON t.product_id = p.product_id
LEFT JOIN sold x ON t.store_id = x.store_id AND t.product_id = x.product_id
WHERE t.quantity <= 10;

CREATE OR REPLACE VIEW warning_revenue_drop AS
WITH history AS (
  SELECT s.city, SUM(o.order_total) / SUM(SUM(o.order_total)) OVER () AS usual_share
  FROM fact_orders o
  JOIN dim_store s ON o.store_id = s.store_id
  WHERE o.source = 'historical'
  GROUP BY s.city
),
recent AS (
  SELECT store_id, order_total
  FROM fact_orders
  WHERE source = 'live'
  ORDER BY order_date DESC
  LIMIT 500
),
live AS (
  SELECT s.city, COUNT(*) AS orders, ROUND(AVG(r.order_total), 2) AS avg_order_value,
         SUM(r.order_total) / SUM(SUM(r.order_total)) OVER () AS recent_share
  FROM recent r
  JOIN dim_store s ON r.store_id = s.store_id
  GROUP BY s.city
)
SELECT h.city,
       IFF(1 - COALESCE(l.recent_share, 0) / h.usual_share >= 0.5, 'Critical', 'Warning') AS severity,
       ROUND(h.usual_share * 100, 1) AS usual_revenue_share_pct,
       ROUND(COALESCE(l.recent_share, 0) * 100, 1) AS recent_revenue_share_pct,
       COALESCE(l.orders, 0) AS orders, l.avg_order_value
FROM history h
LEFT JOIN live l ON h.city = l.city
WHERE 1 - COALESCE(l.recent_share, 0) / h.usual_share >= 0.35;

CREATE OR REPLACE VIEW alerts AS
SELECT 'Delivery delay' AS warning_type, severity, city,
       'On time ' || recent_on_time_pct || '% against a usual ' || usual_on_time_pct || '%; main reason: '
       || COALESCE(main_reason, 'none') AS likely_cause
FROM warning_delivery_delay
UNION ALL
SELECT 'Stockout', severity, city,
       product_name || ' at store ' || store_id || ': ' || units_left || ' left'
FROM warning_stockout
UNION ALL
SELECT 'Revenue drop', severity, city,
       'Share of revenue ' || recent_revenue_share_pct || '% against a usual ' || usual_revenue_share_pct || '%'
FROM warning_revenue_drop;

CREATE OR REPLACE VIEW kpi_pipeline_health AS
SELECT COUNT(*) AS live_status_changes,
       COUNT(DISTINCT order_id) AS live_orders,
       MAX(change_time) AS newest_change_utc,
       DATEDIFF('minute', MAX(change_time), SYSDATE()) AS minutes_since_newest_change
FROM fact_order_events;
