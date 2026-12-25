# Databricks notebook source
# MAGIC %md
# MAGIC # Inventory (live)
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Bronze | [`s3://quickpulse-datalake/bronze/streaming/inventory/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=bronze/streaming/inventory/) |
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/streaming/inventory/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/streaming/inventory/) |
# MAGIC | Quarantine | [`s3://quickpulse-datalake/quarantine/streaming/inventory/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=quarantine/streaming/inventory/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read file

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.window import Window

base = "s3://quickpulse-datalake"

schema = """
op STRING,
ts_ms BIGINT,
after STRUCT<product_id: INT, date: INT, stock_received: INT, damaged_stock: INT>,
source STRUCT<file: STRING, pos: BIGINT, row: INT>
"""

# COMMAND ----------

new = spark.readStream.format("cloudFiles").option("cloudFiles.format", "json").schema(schema).load(base + "/bronze/streaming/inventory/")

(new.writeStream.format("parquet")
    .option("checkpointLocation", base + "/silver/streaming/_checkpoints/inventory")
    .trigger(availableNow=True)
    .start(base + "/silver/streaming/inventory/events")
    .awaitTermination())

events = spark.read.parquet(base + "/silver/streaming/inventory/events")
print(events.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transformations

# COMMAND ----------

# MAGIC %md
# MAGIC ### Flattening the change event

# COMMAND ----------

df = events.select("op", "after.*",
        col("source.file").alias("binlog_file"),
        col("source.pos").alias("binlog_pos"),
        col("source.row").alias("binlog_row"),
        timestamp_millis(col("ts_ms")).alias("change_time"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Dropping duplicates

# COMMAND ----------

df = df.dropDuplicates(["binlog_file", "binlog_pos", "binlog_row"])

# COMMAND ----------

# MAGIC %md
# MAGIC ### Converting the date

# COMMAND ----------

df = df.withColumn("date", date_from_unix_date(col("date")))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Missing Records --> Flagging missing damaged stock

# COMMAND ----------

df = df.withColumn("damaged_stock_missing", col("damaged_stock").isNull())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checking the product

# COMMAND ----------

old_products = spark.read.parquet(base + "/staging/dimensions/dim_product").select("product_id")
new_products = spark.read.parquet(base + "/silver/streaming/products/latest").select("product_id")
products = old_products.union(new_products).distinct().withColumn("known_product", lit(1))

df = df.join(products, "product_id", "left")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Bad Records

# COMMAND ----------

df = df.withColumn("rule_id",
        when(~col("op").isin("c", "u"), 33)
        .when(col("known_product").isNull(), 23)
        .when((col("stock_received") < 0) | (col("damaged_stock") < 0), 24))

df = df.withColumn("reason",
        when(col("rule_id") == 33, "unexpected operation")
        .when(col("rule_id") == 23, "unknown product")
        .when(col("rule_id") == 24, "negative stock"))

quarantine = df.filter(col("rule_id").isNotNull()).drop("known_product").withColumn("status", lit("manual review"))
history = df.filter(col("rule_id").isNull()).drop("rule_id", "reason", "known_product")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Keeping the latest state

# COMMAND ----------

newest = Window.partitionBy("product_id", "date").orderBy(col("binlog_file").desc(), col("binlog_pos").desc(), col("binlog_row").desc())

latest = history.withColumn("n", row_number().over(newest)).filter(col("n") == 1).drop("n", "op")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(history.count())
print(latest.count())
print(quarantine.count())
display(quarantine.groupBy("rule_id", "reason").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Silver Layer

# COMMAND ----------

history.write.mode("overwrite").parquet(base + "/silver/streaming/inventory/history")
latest.write.mode("overwrite").parquet(base + "/silver/streaming/inventory/latest")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Quarantine

# COMMAND ----------

quarantine.write.mode("overwrite").parquet(base + "/quarantine/streaming/inventory")
