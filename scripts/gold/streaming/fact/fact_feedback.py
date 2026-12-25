# Databricks notebook source
# MAGIC %md
# MAGIC # fact_feedback (live)
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/streaming/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/streaming/) |
# MAGIC | Staging | [`s3://quickpulse-datalake/staging/streaming/fact/fact_feedback/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=staging/streaming/fact/fact_feedback/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read files

# COMMAND ----------

base = "s3://quickpulse-datalake"

spark.read.parquet(base + "/silver/streaming/customer_feedback/latest").createOrReplaceTempView("feedback")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Building the table --> Feedback

# COMMAND ----------

fact_feedback = spark.sql("""
    SELECT feedback_id, order_id, customer_id, rating, feedback_category, sentiment, feedback_date,
           'live' AS source
    FROM feedback
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(fact_feedback.count())
print(fact_feedback.select('feedback_id').distinct().count())
display(fact_feedback.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Staging

# COMMAND ----------

fact_feedback.write.mode("overwrite").parquet(base + "/staging/streaming/fact/fact_feedback")
