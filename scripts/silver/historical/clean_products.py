# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Products
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Bronze | [`s3://quickpulse-datalake/bronze/historical/products.csv`](https://s3.console.aws.amazon.com/s3/object/quickpulse-datalake?region=ap-south-1&prefix=bronze/historical/products.csv) |
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/historical/products/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/historical/products/) |
# MAGIC | Quarantine | [`s3://quickpulse-datalake/quarantine/historical/products/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=quarantine/historical/products/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read file

# COMMAND ----------

from pyspark.sql.functions import *

path = "s3://quickpulse-datalake/bronze/historical/products.csv"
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
# MAGIC ### Cleaning category and brand

# COMMAND ----------

df = df.withColumn("category", initcap(trim(col("category"))))
df = df.withColumn("brand", trim(col("brand")))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Bad Records --> Missing brand and negative price

# COMMAND ----------

bad = col("brand").isNull() | (col("price") <= 0)

quarantine = df.filter(bad)
quarantine = quarantine.withColumn("rule_id", when(col("brand").isNull(), 6).otherwise(7))
quarantine = quarantine.withColumn("reason", when(col("brand").isNull(), "missing brand").otherwise("negative price"))

df = df.filter(col("brand").isNotNull() & (col("price") > 0))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(df.count())
print(quarantine.count())
display(df.select("category").distinct())
display(quarantine)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Silver Layer

# COMMAND ----------

df.write.mode("overwrite").parquet("s3://quickpulse-datalake/silver/historical/products")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Quarantine

# COMMAND ----------

quarantine.write.mode("overwrite").parquet("s3://quickpulse-datalake/quarantine/historical/products")
