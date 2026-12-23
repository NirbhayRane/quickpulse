# Databricks notebook source
# MAGIC %md
# MAGIC # Inventory
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Bronze | [`s3://quickpulse-datalake/bronze/historical/inventory.csv`](https://s3.console.aws.amazon.com/s3/object/quickpulse-datalake?region=ap-south-1&prefix=bronze/historical/inventory.csv) |
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/historical/inventory/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/historical/inventory/) |
# MAGIC | Quarantine | [`s3://quickpulse-datalake/quarantine/historical/inventory/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=quarantine/historical/inventory/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read file

# COMMAND ----------

from pyspark.sql.functions import *

path = "s3://quickpulse-datalake/bronze/historical/inventory.csv"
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
columns = df.columns

# COMMAND ----------

# MAGIC %md
# MAGIC ### Fixing date

# COMMAND ----------

df = df.withColumn("date",
        coalesce(expr("try_to_date(date, 'yyyy-MM-dd')"),
                 expr("try_to_date(date, 'dd/MM/yyyy')")))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Bad Records --> Unknown product and negative stock

# COMMAND ----------

products = spark.read.format("csv").option("header", True).option("inferSchema", True).load("s3://quickpulse-datalake/bronze/historical/products.csv")
products = products.select("product_id").distinct().withColumn("known_product", lit(1))

df = df.join(products, "product_id", "left")

df = df.withColumn("rule_id",
        when(col("known_product").isNull(), 23)
        .when((col("stock_received") < 0) | (col("damaged_stock") < 0), 24))

df = df.withColumn("reason",
        when(col("rule_id") == 23, "unknown product")
        .when(col("rule_id") == 24, "negative stock"))

quarantine = df.filter(col("rule_id").isNotNull()).select(columns + ["rule_id", "reason"])
df = df.filter(col("rule_id").isNull()).select(columns)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Missing Records --> Flagging missing damaged stock

# COMMAND ----------

df = df.withColumn("damaged_stock_missing", col("damaged_stock").isNull())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(df.count())
print(quarantine.count())
print(df.filter(col("date").isNull()).count())
print(df.filter(col("damaged_stock_missing")).count())
display(quarantine.groupBy("rule_id", "reason").count().orderBy("rule_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Silver Layer

# COMMAND ----------

df.write.mode("overwrite").parquet("s3://quickpulse-datalake/silver/historical/inventory")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Quarantine

# COMMAND ----------

quarantine.write.mode("overwrite").parquet("s3://quickpulse-datalake/quarantine/historical/inventory")
