# Databricks notebook source
# MAGIC %md
# MAGIC # fact_marketing (live)
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/streaming/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/streaming/) |
# MAGIC | Staging | [`s3://quickpulse-datalake/staging/streaming/fact/fact_marketing/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=staging/streaming/fact/fact_marketing/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read files

# COMMAND ----------

base = "s3://quickpulse-datalake"

spark.read.parquet(base + "/silver/streaming/marketing_performance/latest").createOrReplaceTempView("marketing")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Building the table --> Marketing

# COMMAND ----------

fact_marketing = spark.sql("""
    SELECT campaign_id, campaign_name, date, target_audience, channel, impressions, clicks,
           conversions, spend, revenue_generated, roas
    FROM marketing
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(fact_marketing.count())
print(fact_marketing.select('campaign_id').distinct().count())
display(fact_marketing.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Staging

# COMMAND ----------

fact_marketing.write.mode("overwrite").parquet(base + "/staging/streaming/fact/fact_marketing")
