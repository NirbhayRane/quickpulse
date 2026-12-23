# Databricks notebook source
# MAGIC %md
# MAGIC # fact_order_items
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/historical/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/historical/) |
# MAGIC | Staging | [`s3://quickpulse-datalake/staging/fact/fact_order_items/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=staging/fact/fact_order_items/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read files

# COMMAND ----------

base = "s3://quickpulse-datalake"

spark.read.parquet(base + "/silver/historical/orders").createOrReplaceTempView("orders")
spark.read.parquet(base + "/silver/historical/recovered/orders").createOrReplaceTempView("recovered_orders")
spark.read.parquet(base + "/silver/historical/order_items").createOrReplaceTempView("order_items")
spark.read.parquet(base + "/silver/historical/recovered/order_items").createOrReplaceTempView("recovered_items")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Building the table --> Items with line total

# COMMAND ----------

fact_order_items = spark.sql("""
    WITH all_orders AS (
        SELECT * FROM orders
        UNION ALL
        SELECT * FROM recovered_orders
    ),
    all_items AS (
        SELECT order_id, product_id, quantity, unit_price FROM order_items
        UNION ALL
        SELECT order_id, product_id, quantity, unit_price FROM recovered_items
    )
    SELECT i.order_id, i.product_id, i.quantity, i.unit_price,
           round(i.quantity * i.unit_price, 2) AS line_total,
           to_date(o.order_date) AS order_date_key, o.store_id
    FROM all_items i
    JOIN all_orders o ON i.order_id = o.order_id
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(fact_order_items.count())
print(fact_order_items.filter("line_total IS NULL OR line_total <= 0").count())
display(fact_order_items.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Staging

# COMMAND ----------

fact_order_items.write.mode("overwrite").parquet(base + "/staging/fact/fact_order_items")
