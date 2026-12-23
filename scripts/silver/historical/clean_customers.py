# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Customers
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Bronze | [`s3://quickpulse-datalake/bronze/historical/customers.csv`](https://s3.console.aws.amazon.com/s3/object/quickpulse-datalake?region=ap-south-1&prefix=bronze/historical/customers.csv) |
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/historical/customers/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/historical/customers/) |
# MAGIC | Quarantine | none for this table |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read file

# COMMAND ----------

from pyspark.sql.functions import *

path = "s3://quickpulse-datalake/bronze/historical/customers.csv"
df = spark.read.format("csv").option("header", True).option("inferSchema", True).load(path)
print(df.count())
df.printSchema()
display(df.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transformations

# COMMAND ----------

# MAGIC %md
# MAGIC ### Dropping duplicates

# COMMAND ----------

df = df.dropDuplicates()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Fixing phone numbers

# COMMAND ----------

df = df.withColumn("phone", when(col("phone").isNotNull(), concat(lit("+"), col("phone").cast("string"))))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cleaning names and emails

# COMMAND ----------

df = df.withColumn("customer_name", initcap(trim(col("customer_name"))))
df = df.withColumn("email", lower(regexp_replace(col("email"), "\\s+", "")))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Fixing registration date

# COMMAND ----------

df = df.withColumn("registration_date",
        coalesce(expr("try_to_date(registration_date, 'yyyy-MM-dd')"),
                 expr("try_to_date(registration_date, 'dd/MM/yyyy')")))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Missing Records --> Flagging missing phone

# COMMAND ----------

df = df.withColumn("phone_missing", col("phone").isNull())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(df.count())
print(df.filter(col("registration_date").isNull()).count())
print(df.filter(col("phone_missing")).count())
display(df.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Silver Layer

# COMMAND ----------

df.write.mode("overwrite").parquet("s3://quickpulse-datalake/silver/historical/customers")
