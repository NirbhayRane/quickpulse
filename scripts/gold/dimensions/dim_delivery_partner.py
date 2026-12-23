# Databricks notebook source
# MAGIC %md
# MAGIC # dim_delivery_partner
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/historical/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/historical/) |
# MAGIC | Staging | [`s3://quickpulse-datalake/staging/dimensions/dim_delivery_partner/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=staging/dimensions/dim_delivery_partner/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read files

# COMMAND ----------

base = "s3://quickpulse-datalake"

spark.read.parquet(base + "/silver/historical/orders").createOrReplaceTempView("orders")
spark.read.parquet(base + "/silver/historical/recovered/orders").createOrReplaceTempView("recovered_orders")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Building the table --> One store for each partner

# COMMAND ----------

dim_delivery_partner = spark.sql("""
    WITH all_orders AS (
        SELECT * FROM orders
        UNION ALL
        SELECT * FROM recovered_orders
    )
    SELECT DISTINCT delivery_partner_id, store_id
    FROM all_orders
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(dim_delivery_partner.count())
print(dim_delivery_partner.select("delivery_partner_id").distinct().count())
display(dim_delivery_partner.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Staging

# COMMAND ----------

dim_delivery_partner.write.mode("overwrite").parquet(base + "/staging/dimensions/dim_delivery_partner")
