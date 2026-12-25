# Databricks notebook source
# MAGIC %md
# MAGIC # fact_inventory_monthly (live)
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/streaming/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/streaming/) |
# MAGIC | Staging | [`s3://quickpulse-datalake/staging/streaming/fact/fact_inventory_monthly/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=staging/streaming/fact/fact_inventory_monthly/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read files

# COMMAND ----------

base = "s3://quickpulse-datalake"

spark.read.parquet(base + "/silver/streaming/inventory/latest").createOrReplaceTempView("inventory")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Building the table --> Monthly totals added up from the daily rows

# COMMAND ----------

fact_inventory_monthly = spark.sql("""
    SELECT product_id, CAST(date_trunc('MONTH', date) AS DATE) AS date,
           CAST(SUM(stock_received) AS INT) AS stock_received,
           CAST(SUM(damaged_stock) AS INT) AS damaged_stock
    FROM inventory
    GROUP BY product_id, date_trunc('MONTH', date)
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(fact_inventory_monthly.count())
print(fact_inventory_monthly.select('product_id', 'date').distinct().count())
display(fact_inventory_monthly.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Staging

# COMMAND ----------

fact_inventory_monthly.write.mode("overwrite").parquet(base + "/staging/streaming/fact/fact_inventory_monthly")
