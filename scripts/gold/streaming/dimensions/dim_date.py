# Databricks notebook source
# MAGIC %md
# MAGIC # dim_date (live)
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/streaming/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/streaming/) |
# MAGIC | Staging | [`s3://quickpulse-datalake/staging/streaming/dimensions/dim_date/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=staging/streaming/dimensions/dim_date/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read files

# COMMAND ----------

base = "s3://quickpulse-datalake"

spark.read.parquet(base + "/silver/streaming/orders/latest").createOrReplaceTempView("orders")
spark.read.parquet(base + "/silver/streaming/inventory/latest").createOrReplaceTempView("inventory")
spark.read.parquet(base + "/silver/streaming/marketing_performance/latest").createOrReplaceTempView("marketing")
spark.read.parquet(base + "/staging/dimensions/dim_date").createOrReplaceTempView("calendar")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Building the table --> Live dates that the calendar does not have yet

# COMMAND ----------

dim_date = spark.sql("""
    WITH live_dates AS (
        SELECT to_date(order_date) AS date FROM orders
        UNION
        SELECT date FROM inventory
        UNION
        SELECT date FROM marketing
    )
    SELECT date, year(date) AS year, month(date) AS month, day(date) AS day, date_format(date, 'EEEE') AS day_name
    FROM live_dates
    WHERE date NOT IN (SELECT date FROM calendar)
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(dim_date.count())
print(dim_date.select('date').distinct().count())
display(dim_date.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Staging

# COMMAND ----------

dim_date.write.mode("overwrite").parquet(base + "/staging/streaming/dimensions/dim_date")
