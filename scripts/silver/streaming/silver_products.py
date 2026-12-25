# Databricks notebook source
# MAGIC %md
# MAGIC # Products (live)
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Bronze | [`s3://quickpulse-datalake/bronze/streaming/products/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=bronze/streaming/products/) |
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/streaming/products/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/streaming/products/) |
# MAGIC | Quarantine | [`s3://quickpulse-datalake/quarantine/streaming/products/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=quarantine/streaming/products/) |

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
after STRUCT<product_id: INT, product_name: STRING, category: STRING, brand: STRING, price: STRING, mrp: STRING, margin_percentage: STRING>,
source STRUCT<file: STRING, pos: BIGINT, row: INT>
"""

# COMMAND ----------

new = spark.readStream.format("cloudFiles").option("cloudFiles.format", "json").schema(schema).load(base + "/bronze/streaming/products/")

(new.writeStream.format("parquet")
    .option("checkpointLocation", base + "/silver/streaming/_checkpoints/products")
    .trigger(availableNow=True)
    .start(base + "/silver/streaming/products/events")
    .awaitTermination())

events = spark.read.parquet(base + "/silver/streaming/products/events")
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
# MAGIC ### Cleaning category and converting prices

# COMMAND ----------

df = df.withColumn("category", trim(col("category")))
df = df.withColumn("price", col("price").cast("double"))
df = df.withColumn("mrp", col("mrp").cast("double"))
df = df.withColumn("margin_percentage", col("margin_percentage").cast("double"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Bad Records

# COMMAND ----------

df = df.withColumn("rule_id",
        when(~col("op").isin("c", "u"), 33)
        .when(col("brand").isNull(), 6)
        .when(col("price").isNull() | (col("price") <= 0), 7))

df = df.withColumn("reason",
        when(col("rule_id") == 33, "unexpected operation")
        .when(col("rule_id") == 6, "missing brand")
        .when(col("rule_id") == 7, "negative price"))

quarantine = df.filter(col("rule_id").isNotNull()).withColumn("status", lit("manual review"))
history = df.filter(col("rule_id").isNull()).drop("rule_id", "reason")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Keeping the latest state

# COMMAND ----------

newest = Window.partitionBy("product_id").orderBy(col("binlog_file").desc(), col("binlog_pos").desc(), col("binlog_row").desc())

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

history.write.mode("overwrite").parquet(base + "/silver/streaming/products/history")
latest.write.mode("overwrite").parquet(base + "/silver/streaming/products/latest")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Quarantine

# COMMAND ----------

quarantine.write.mode("overwrite").parquet(base + "/quarantine/streaming/products")
