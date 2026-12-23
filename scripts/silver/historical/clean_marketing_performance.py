# Databricks notebook source
# MAGIC %md
# MAGIC # Marketing performance
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Bronze | [`s3://quickpulse-datalake/bronze/historical/marketing_performance.csv`](https://s3.console.aws.amazon.com/s3/object/quickpulse-datalake?region=ap-south-1&prefix=bronze/historical/marketing_performance.csv) |
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/historical/marketing_performance/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/historical/marketing_performance/) |
# MAGIC | Quarantine | [`s3://quickpulse-datalake/quarantine/historical/marketing_performance/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=quarantine/historical/marketing_performance/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read file

# COMMAND ----------

from pyspark.sql.functions import *

path = "s3://quickpulse-datalake/bronze/historical/marketing_performance.csv"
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
# MAGIC ### Fixing date

# COMMAND ----------

df = df.withColumn("date",
        coalesce(expr("try_to_date(date, 'yyyy-MM-dd')"),
                 expr("try_to_date(date, 'dd/MM/yyyy')")))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cleaning channel

# COMMAND ----------

df = df.withColumn("channel",
        when(upper(trim(col("channel"))) == "SMS", "SMS")
        .otherwise(initcap(trim(col("channel")))))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Missing Records --> Calculating missing roas

# COMMAND ----------

df = df.withColumn("roas",
        coalesce(col("roas"), round(col("revenue_generated") / col("spend"), 2)))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Bad Records --> Clicks above impressions

# COMMAND ----------

bad = col("clicks") > col("impressions")

quarantine = df.filter(bad)
quarantine = quarantine.withColumn("rule_id", lit(31))
quarantine = quarantine.withColumn("reason", lit("clicks above impressions"))

df = df.filter(~bad)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(df.count())
print(quarantine.count())
print(df.filter(col("date").isNull()).count())
print(df.filter(col("roas").isNull()).count())
display(df.select("channel").distinct())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Silver Layer

# COMMAND ----------

df.write.mode("overwrite").parquet("s3://quickpulse-datalake/silver/historical/marketing_performance")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Quarantine

# COMMAND ----------

quarantine.write.mode("overwrite").parquet("s3://quickpulse-datalake/quarantine/historical/marketing_performance")
