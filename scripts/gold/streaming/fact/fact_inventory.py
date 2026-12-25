# Databricks notebook source
# MAGIC %md
# MAGIC # fact_inventory (live)
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/streaming/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/streaming/) |
# MAGIC | Staging | [`s3://quickpulse-datalake/staging/streaming/fact/fact_inventory/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=staging/streaming/fact/fact_inventory/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read files

# COMMAND ----------

base = "s3://quickpulse-datalake"

spark.read.parquet(base + "/silver/streaming/inventory/latest").createOrReplaceTempView("inventory")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Building the table --> Daily inventory

# COMMAND ----------

fact_inventory = spark.sql("""
    SELECT product_id, date, stock_received, damaged_stock, damaged_stock_missing
    FROM inventory
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(fact_inventory.count())
print(fact_inventory.select('product_id', 'date').distinct().count())
display(fact_inventory.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Staging

# COMMAND ----------

fact_inventory.write.mode("overwrite").parquet(base + "/staging/streaming/fact/fact_inventory")
