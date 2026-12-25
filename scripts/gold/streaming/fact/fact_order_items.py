# Databricks notebook source
# MAGIC %md
# MAGIC # fact_order_items (live)
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/streaming/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/streaming/) |
# MAGIC | Staging | [`s3://quickpulse-datalake/staging/streaming/fact/fact_order_items/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=staging/streaming/fact/fact_order_items/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read files

# COMMAND ----------

base = "s3://quickpulse-datalake"

spark.read.parquet(base + "/silver/streaming/orders/latest").createOrReplaceTempView("orders")
spark.read.parquet(base + "/silver/streaming/order_items/latest").createOrReplaceTempView("order_items")
spark.read.parquet(base + "/silver/streaming/recovered/order_items").createOrReplaceTempView("recovered_items")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Building the table --> Items with line total, including recovered ones

# COMMAND ----------

fact_order_items = spark.sql("""
    WITH all_items AS (
        SELECT order_id, product_id, quantity, unit_price FROM order_items
        UNION ALL
        SELECT order_id, product_id, quantity, unit_price FROM recovered_items
    )
    SELECT i.order_id, i.product_id, i.quantity, i.unit_price,
           round(i.quantity * i.unit_price, 2) AS line_total,
           to_date(o.order_date) AS order_date_key, o.store_id, 'live' AS source
    FROM all_items i
    JOIN orders o ON i.order_id = o.order_id
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(fact_order_items.count())
print(fact_order_items.select('order_id', 'product_id').distinct().count())
print(fact_order_items.filter("line_total IS NULL OR line_total <= 0").count())
display(fact_order_items.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Staging

# COMMAND ----------

fact_order_items.write.mode("overwrite").parquet(base + "/staging/streaming/fact/fact_order_items")
