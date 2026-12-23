# Databricks notebook source
# MAGIC %md
# MAGIC # dim_date
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/historical/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/historical/) |
# MAGIC | Staging | [`s3://quickpulse-datalake/staging/dimensions/dim_date/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=staging/dimensions/dim_date/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read files

# COMMAND ----------

base = "s3://quickpulse-datalake"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Building the table --> One row for each day

# COMMAND ----------

dim_date = spark.sql("""
    SELECT date,
           year(date) AS year,
           month(date) AS month,
           day(date) AS day,
           date_format(date, 'EEEE') AS day_name
    FROM (SELECT explode(sequence(to_date('2025-01-01'), to_date('2026-12-31'), interval 1 day)) AS date)
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(dim_date.count())
display(dim_date.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Staging

# COMMAND ----------

dim_date.write.mode("overwrite").parquet(base + "/staging/dimensions/dim_date")
