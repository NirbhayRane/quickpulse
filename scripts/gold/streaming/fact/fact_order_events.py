# Databricks notebook source
# MAGIC %md
# MAGIC # fact_order_events (live)
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/streaming/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/streaming/) |
# MAGIC | Staging | [`s3://quickpulse-datalake/staging/streaming/fact/fact_order_events/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=staging/streaming/fact/fact_order_events/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read files

# COMMAND ----------

base = "s3://quickpulse-datalake"

spark.read.parquet(base + "/silver/streaming/orders/history").createOrReplaceTempView("history")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Building the table --> One row for each status change

# COMMAND ----------

fact_order_events = spark.sql("""
    WITH changes AS (
        SELECT order_id, order_status, change_time, binlog_file, binlog_pos, binlog_row,
               lag(order_status) OVER (PARTITION BY order_id ORDER BY binlog_file, binlog_pos, binlog_row) AS previous_status
        FROM history
    )
    SELECT order_id, previous_status, order_status, change_time, binlog_file, binlog_pos, binlog_row
    FROM changes
    WHERE previous_status IS NULL OR previous_status <> order_status
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(fact_order_events.count())
print(fact_order_events.select('binlog_file', 'binlog_pos', 'binlog_row').distinct().count())
display(fact_order_events.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Staging

# COMMAND ----------

fact_order_events.write.mode("overwrite").parquet(base + "/staging/streaming/fact/fact_order_events")
