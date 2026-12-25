# Databricks notebook source
# MAGIC %md
# MAGIC # fact_stock (live)
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/streaming/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/streaming/) |
# MAGIC | Staging | [`s3://quickpulse-datalake/staging/streaming/fact/fact_stock/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=staging/streaming/fact/fact_stock/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read files

# COMMAND ----------

base = "s3://quickpulse-datalake"

spark.read.parquet(base + "/silver/streaming/stock/latest").createOrReplaceTempView("stock")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Building the table --> Current stock for each store and product

# COMMAND ----------

fact_stock = spark.sql("""
    SELECT store_id, product_id, quantity, change_time AS updated_time
    FROM stock
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(fact_stock.count())
print(fact_stock.select('store_id', 'product_id').distinct().count())
display(fact_stock.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Staging

# COMMAND ----------

fact_stock.write.mode("overwrite").parquet(base + "/staging/streaming/fact/fact_stock")
