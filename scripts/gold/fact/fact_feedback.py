# Databricks notebook source
# MAGIC %md
# MAGIC # fact_feedback
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/historical/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/historical/) |
# MAGIC | Staging | [`s3://quickpulse-datalake/staging/fact/fact_feedback/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=staging/fact/fact_feedback/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read files

# COMMAND ----------

base = "s3://quickpulse-datalake"

spark.read.parquet(base + "/silver/historical/customer_feedback").createOrReplaceTempView("feedback")
spark.read.parquet(base + "/silver/historical/recovered/customer_feedback").createOrReplaceTempView("recovered_feedback")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Building the table

# COMMAND ----------

fact_feedback = spark.sql("""
    SELECT feedback_id, order_id, customer_id, rating, feedback_category, sentiment, feedback_date
    FROM feedback

    UNION ALL

    SELECT feedback_id, order_id, customer_id, rating, feedback_category, sentiment, feedback_date
    FROM recovered_feedback
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(fact_feedback.count())
print(fact_feedback.select("feedback_id").distinct().count())
display(fact_feedback.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Staging

# COMMAND ----------

fact_feedback.write.mode("overwrite").parquet(base + "/staging/fact/fact_feedback")
