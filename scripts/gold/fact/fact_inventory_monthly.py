# Databricks notebook source
# MAGIC %md
# MAGIC # fact_inventory_monthly
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/historical/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/historical/) |
# MAGIC | Staging | [`s3://quickpulse-datalake/staging/fact/fact_inventory_monthly/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=staging/fact/fact_inventory_monthly/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read files

# COMMAND ----------

base = "s3://quickpulse-datalake"

spark.read.parquet(base + "/silver/historical/inventory_monthly").createOrReplaceTempView("inventory_monthly")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Building the table

# COMMAND ----------

fact_inventory_monthly = spark.sql("""
    SELECT product_id, date, stock_received, damaged_stock
    FROM inventory_monthly
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(fact_inventory_monthly.count())
print(fact_inventory_monthly.select("product_id", "date").distinct().count())
display(fact_inventory_monthly.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Staging

# COMMAND ----------

fact_inventory_monthly.write.mode("overwrite").parquet(base + "/staging/fact/fact_inventory_monthly")
