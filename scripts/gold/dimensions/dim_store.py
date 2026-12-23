# Databricks notebook source
# MAGIC %md
# MAGIC # dim_store
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/historical/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/historical/) |
# MAGIC | Staging | [`s3://quickpulse-datalake/staging/dimensions/dim_store/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=staging/dimensions/dim_store/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read files

# COMMAND ----------

base = "s3://quickpulse-datalake"

spark.read.parquet(base + "/silver/historical/orders").createOrReplaceTempView("orders")
spark.read.parquet(base + "/silver/historical/recovered/orders").createOrReplaceTempView("recovered_orders")
spark.read.parquet(base + "/silver/historical/customers").createOrReplaceTempView("customers")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Building the table --> One city for each store

# COMMAND ----------

dim_store = spark.sql("""
    WITH all_orders AS (
        SELECT * FROM orders
        UNION ALL
        SELECT * FROM recovered_orders
    )
    SELECT DISTINCT o.store_id,
           regexp_extract(c.address, ', ([^,]+)-[0-9]{6}$', 1) AS city
    FROM all_orders o
    JOIN customers c ON o.customer_id = c.customer_id
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(dim_store.count())
print(dim_store.select("store_id").distinct().count())
display(dim_store.orderBy("store_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Staging

# COMMAND ----------

dim_store.write.mode("overwrite").parquet(base + "/staging/dimensions/dim_store")
