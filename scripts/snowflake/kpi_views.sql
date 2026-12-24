USE SCHEMA quickpulse.gold;

-- Sales
CREATE OR REPLACE VIEW kpi_total_orders AS
SELECT DATE_TRUNC('month', order_date_key) AS month, COUNT(*) AS total_orders
FROM fact_orders GROUP BY 1;

CREATE OR REPLACE VIEW kpi_revenue AS
SELECT DATE_TRUNC('month', order_date_key) AS month, SUM(order_total) AS revenue
FROM fact_orders GROUP BY 1;

CREATE OR REPLACE VIEW kpi_avg_order_value AS
SELECT DATE_TRUNC('month', order_date_key) AS month, ROUND(AVG(order_total), 2) AS avg_order_value
FROM fact_orders GROUP BY 1;

CREATE OR REPLACE VIEW kpi_units_sold AS
SELECT DATE_TRUNC('month', order_date_key) AS month, SUM(quantity) AS units_sold
FROM fact_order_items GROUP BY 1;

CREATE OR REPLACE VIEW kpi_top_products AS
SELECT p.product_id, p.product_name, p.category,
       SUM(i.quantity) AS units_sold,
       SUM(i.line_total) AS revenue,
       RANK() OVER (ORDER BY SUM(i.quantity) DESC) AS rank_by_units,
       RANK() OVER (ORDER BY SUM(i.line_total) DESC) AS rank_by_revenue
FROM fact_order_items i JOIN dim_product p ON i.product_id = p.product_id
GROUP BY 1, 2, 3;

CREATE OR REPLACE VIEW kpi_revenue_by_category AS
SELECT p.category, SUM(i.line_total) AS revenue
FROM fact_order_items i JOIN dim_product p ON i.product_id = p.product_id
GROUP BY 1;

CREATE OR REPLACE VIEW kpi_revenue_by_city_store AS
SELECT s.city, o.store_id, SUM(o.order_total) AS revenue
FROM fact_orders o JOIN dim_store s ON o.store_id = s.store_id
GROUP BY 1, 2;

CREATE OR REPLACE VIEW kpi_payment_mix AS
SELECT payment_method, COUNT(*) AS orders,
       ROUND(100 * RATIO_TO_REPORT(COUNT(*)) OVER (), 2) AS share_pct
FROM fact_orders GROUP BY 1;

CREATE OR REPLACE VIEW kpi_revenue_mom AS
SELECT month, revenue,
       LAG(revenue) OVER (ORDER BY month) AS previous_revenue,
       ROUND(100 * (revenue - LAG(revenue) OVER (ORDER BY month))
             / NULLIF(LAG(revenue) OVER (ORDER BY month), 0), 2) AS change_pct
FROM kpi_revenue;

-- Customers
CREATE OR REPLACE VIEW kpi_active_customers AS
SELECT DATE_TRUNC('month', order_date_key) AS month, COUNT(DISTINCT customer_id) AS active_customers
FROM fact_orders GROUP BY 1;

CREATE OR REPLACE VIEW kpi_repeat_purchase_rate AS
SELECT COUNT_IF(orders >= 2) AS repeat_customers,
       COUNT(*) AS customers_with_orders,
       ROUND(100 * COUNT_IF(orders >= 2) / COUNT(*), 2) AS repeat_rate_pct
FROM (SELECT customer_id, COUNT(*) AS orders FROM fact_orders GROUP BY 1);

CREATE OR REPLACE VIEW kpi_new_customers AS
SELECT DATE_TRUNC('month', registration_date) AS month, COUNT(*) AS new_customers
FROM dim_customer GROUP BY 1;

-- Delivery
CREATE OR REPLACE VIEW kpi_on_time_rate AS
SELECT DATE_TRUNC('month', order_date_key) AS month,
       ROUND(100 * COUNT_IF(delivery_status = 'On Time') / COUNT(*), 2) AS on_time_rate_pct
FROM fact_orders GROUP BY 1;

CREATE OR REPLACE VIEW kpi_avg_late_delay AS
SELECT DATE_TRUNC('month', order_date_key) AS month,
       COUNT(*) AS late_orders,
       ROUND(AVG(delivery_time_minutes), 2) AS avg_late_minutes
FROM fact_orders WHERE delivery_time_minutes > 0 GROUP BY 1;

CREATE OR REPLACE VIEW kpi_delay_reasons AS
SELECT reasons_if_delayed AS reason, COUNT(*) AS orders,
       ROUND(100 * RATIO_TO_REPORT(COUNT(*)) OVER (), 2) AS share_pct
FROM fact_orders
WHERE delivery_status <> 'On Time' AND NULLIF(reasons_if_delayed, '') IS NOT NULL
GROUP BY 1;

CREATE OR REPLACE VIEW kpi_partner_load AS
SELECT delivery_partner_id, store_id, COUNT(*) AS orders
FROM fact_orders GROUP BY 1, 2;

-- Feedback
CREATE OR REPLACE VIEW kpi_avg_rating AS
SELECT DATE_TRUNC('month', feedback_date) AS month, ROUND(AVG(rating), 2) AS avg_rating
FROM fact_feedback GROUP BY 1;

CREATE OR REPLACE VIEW kpi_sentiment_mix AS
SELECT sentiment, COUNT(*) AS feedback,
       ROUND(100 * RATIO_TO_REPORT(COUNT(*)) OVER (), 2) AS share_pct
FROM fact_feedback GROUP BY 1;

CREATE OR REPLACE VIEW kpi_rating_by_category AS
SELECT feedback_category, ROUND(AVG(rating), 2) AS avg_rating, COUNT(*) AS feedback
FROM fact_feedback GROUP BY 1;

-- Inventory
CREATE OR REPLACE VIEW kpi_damaged_stock_rate AS
SELECT DATE_TRUNC('month', date) AS month,
       ROUND(100 * SUM(damaged_stock) / NULLIF(SUM(stock_received), 0), 2) AS damaged_rate_pct
FROM fact_inventory WHERE damaged_stock IS NOT NULL GROUP BY 1;

-- Marketing
CREATE OR REPLACE VIEW kpi_roas_by_channel AS
SELECT channel, ROUND(SUM(revenue_generated) / NULLIF(SUM(spend), 0), 2) AS roas
FROM fact_marketing GROUP BY 1;

CREATE OR REPLACE VIEW kpi_click_through_rate AS
SELECT channel, ROUND(100 * SUM(clicks) / NULLIF(SUM(impressions), 0), 2) AS ctr_pct
FROM fact_marketing GROUP BY 1;

CREATE OR REPLACE VIEW kpi_conversion_rate AS
SELECT channel, ROUND(100 * SUM(conversions) / NULLIF(SUM(clicks), 0), 2) AS conversion_rate_pct
FROM fact_marketing GROUP BY 1;

CREATE OR REPLACE VIEW kpi_cost_per_conversion AS
SELECT channel, ROUND(SUM(spend) / NULLIF(SUM(conversions), 0), 2) AS cost_per_conversion
FROM fact_marketing GROUP BY 1;
