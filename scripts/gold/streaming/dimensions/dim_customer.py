# Databricks notebook source
# MAGIC %md
# MAGIC # dim_customer (live)
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/streaming/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/streaming/) |
# MAGIC | Staging | [`s3://quickpulse-datalake/staging/streaming/dimensions/dim_customer/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=staging/streaming/dimensions/dim_customer/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read files

# COMMAND ----------

base = "s3://quickpulse-datalake"

spark.read.parquet(base + "/silver/streaming/customers/latest").createOrReplaceTempView("customers")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Building the table --> New customers

# COMMAND ----------

dim_customer = spark.sql("""
    SELECT customer_id, customer_name, email, phone, phone_missing, area, pincode,
           regexp_extract(address, ', ([^,]+)-[0-9]{6}$', 1) AS city,
           registration_date, customer_segment
    FROM customers
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(dim_customer.count())
print(dim_customer.select('customer_id').distinct().count())
print(dim_customer.filter("city = ''").count())
display(dim_customer.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Staging

# COMMAND ----------

dim_customer.write.mode("overwrite").parquet(base + "/staging/streaming/dimensions/dim_customer")
