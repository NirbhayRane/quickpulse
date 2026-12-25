# Databricks notebook source
# MAGIC %md
# MAGIC # dim_delivery_partner (live)
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/streaming/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/streaming/) |
# MAGIC | Staging | [`s3://quickpulse-datalake/staging/streaming/dimensions/dim_delivery_partner/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=staging/streaming/dimensions/dim_delivery_partner/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read files

# COMMAND ----------

base = "s3://quickpulse-datalake"

spark.read.parquet(base + "/silver/streaming/delivery_partners/latest").createOrReplaceTempView("partners")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Building the table --> Partners that changed, with their status

# COMMAND ----------

dim_delivery_partner = spark.sql("""
    SELECT delivery_partner_id, store_id, partner_status
    FROM partners
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(dim_delivery_partner.count())
print(dim_delivery_partner.select('delivery_partner_id').distinct().count())
display(dim_delivery_partner.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Staging

# COMMAND ----------

dim_delivery_partner.write.mode("overwrite").parquet(base + "/staging/streaming/dimensions/dim_delivery_partner")
