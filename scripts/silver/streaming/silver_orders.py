# Databricks notebook source
# MAGIC %md
# MAGIC # Orders (live)
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Bronze | [`s3://quickpulse-datalake/bronze/streaming/orders/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=bronze/streaming/orders/) |
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/streaming/orders/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/streaming/orders/) |
# MAGIC | Quarantine | [`s3://quickpulse-datalake/quarantine/streaming/orders/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=quarantine/streaming/orders/) |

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
after STRUCT<order_id: INT, customer_id: INT, order_date: BIGINT, promised_delivery_time: BIGINT,
             actual_delivery_time: BIGINT, delivery_status: STRING, order_status: STRING,
             order_total: STRING, payment_method: STRING, delivery_partner_id: INT, store_id: INT>,
source STRUCT<file: STRING, pos: BIGINT, row: INT>
"""

# COMMAND ----------

new = spark.readStream.format("cloudFiles").option("cloudFiles.format", "json").schema(schema).load(base + "/bronze/streaming/orders/")

(new.writeStream.format("parquet")
    .option("checkpointLocation", base + "/silver/streaming/_checkpoints/orders")
    .trigger(availableNow=True)
    .start(base + "/silver/streaming/orders/events")
    .awaitTermination())

events = spark.read.parquet(base + "/silver/streaming/orders/events")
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
# MAGIC ### Converting dates and total

# COMMAND ----------

df = df.withColumn("order_date", timestamp_millis(col("order_date")))
df = df.withColumn("promised_delivery_time", timestamp_millis(col("promised_delivery_time")))
df = df.withColumn("actual_delivery_time", timestamp_millis(col("actual_delivery_time")))
df = df.withColumn("order_total", col("order_total").cast("double"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Bad Records --> Unexpected change, missing customer and bad total

# COMMAND ----------

df = df.withColumn("rule_id",
        when(~col("op").isin("c", "u"), 33)
        .when(col("customer_id").isNull(), 11)
        .when(col("order_total").isNull() | (col("order_total") <= 0), 10))

df = df.withColumn("reason",
        when(col("rule_id") == 33, "unexpected operation")
        .when(col("rule_id") == 11, "missing customer_id")
        .when(col("rule_id") == 10, "missing or negative total"))

quarantine = df.filter(col("rule_id").isNotNull()).withColumn("status", lit("manual review"))
history = df.filter(col("rule_id").isNull()).drop("rule_id", "reason")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Keeping the latest state of each order

# COMMAND ----------

newest = Window.partitionBy("order_id").orderBy(col("binlog_file").desc(), col("binlog_pos").desc(), col("binlog_row").desc())

latest = history.withColumn("n", row_number().over(newest)).filter(col("n") == 1).drop("n", "op")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(history.count())
print(latest.count())
print(quarantine.count())
display(latest.groupBy("order_status").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Silver Layer

# COMMAND ----------

history.write.mode("overwrite").parquet(base + "/silver/streaming/orders/history")
latest.write.mode("overwrite").parquet(base + "/silver/streaming/orders/latest")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Quarantine

# COMMAND ----------

quarantine.write.mode("overwrite").parquet(base + "/quarantine/streaming/orders")
