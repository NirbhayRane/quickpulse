# Databricks notebook source
# MAGIC %md
# MAGIC # fact_orders
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/historical/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/historical/) |
# MAGIC | Staging | [`s3://quickpulse-datalake/staging/fact/fact_orders/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=staging/fact/fact_orders/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read files

# COMMAND ----------

base = "s3://quickpulse-datalake"

spark.read.parquet(base + "/silver/historical/orders").createOrReplaceTempView("orders")
spark.read.parquet(base + "/silver/historical/recovered/orders").createOrReplaceTempView("recovered_orders")
spark.read.parquet(base + "/silver/historical/delivery_performance").createOrReplaceTempView("delivery")
spark.read.parquet(base + "/silver/historical/recovered/delivery_performance").createOrReplaceTempView("recovered_delivery")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Building the table --> Orders with their delivery details

# COMMAND ----------

fact_orders = spark.sql("""
    WITH all_orders AS (
        SELECT * FROM orders
        UNION ALL
        SELECT * FROM recovered_orders
    ),
    all_delivery AS (
        SELECT * FROM delivery
        UNION ALL
        SELECT * FROM recovered_delivery
    )
    SELECT o.order_id, o.customer_id, o.store_id, o.delivery_partner_id,
           to_date(o.order_date) AS order_date_key, o.order_date,
           o.promised_delivery_time, o.actual_delivery_time, o.delivery_status,
           o.payment_method, o.order_total,
           d.delivery_time_minutes, d.distance_km, d.reasons_if_delayed
    FROM all_orders o
    LEFT JOIN all_delivery d ON o.order_id = d.order_id
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(fact_orders.count())
print(fact_orders.select("order_id").distinct().count())
print(fact_orders.filter("distance_km IS NULL").count())
display(fact_orders.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Staging

# COMMAND ----------

fact_orders.write.mode("overwrite").parquet(base + "/staging/fact/fact_orders")
