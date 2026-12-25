# Databricks notebook source
# MAGIC %md
# MAGIC # Delivery performance (live)
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Bronze | [`s3://quickpulse-datalake/bronze/streaming/delivery_performance/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=bronze/streaming/delivery_performance/) |
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/streaming/delivery_performance/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/streaming/delivery_performance/) |
# MAGIC | Quarantine | [`s3://quickpulse-datalake/quarantine/streaming/delivery_performance/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=quarantine/streaming/delivery_performance/) |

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
after STRUCT<order_id: INT, delivery_partner_id: INT, promised_time: BIGINT, actual_time: BIGINT, delivery_time_minutes: INT, distance_km: STRING, delivery_status: STRING, reasons_if_delayed: STRING>,
source STRUCT<file: STRING, pos: BIGINT, row: INT>
"""

# COMMAND ----------

new = spark.readStream.format("cloudFiles").option("cloudFiles.format", "json").schema(schema).load(base + "/bronze/streaming/delivery_performance/")

(new.writeStream.format("parquet")
    .option("checkpointLocation", base + "/silver/streaming/_checkpoints/delivery_performance")
    .trigger(availableNow=True)
    .start(base + "/silver/streaming/delivery_performance/events")
    .awaitTermination())

events = spark.read.parquet(base + "/silver/streaming/delivery_performance/events")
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
# MAGIC ### Converting dates and distance

# COMMAND ----------

df = df.withColumn("promised_time", timestamp_millis(col("promised_time")))
df = df.withColumn("actual_time", timestamp_millis(col("actual_time")))
df = df.withColumn("distance_km", col("distance_km").cast("double"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checking the order

# COMMAND ----------

good_orders = spark.read.parquet(base + "/silver/streaming/orders/latest").select("order_id", col("customer_id").alias("order_customer_id")).withColumn("good_order", lit(1))
bad_orders = spark.read.parquet(base + "/quarantine/streaming/orders").select("order_id").distinct().withColumn("bad_order", lit(1))

df = df.join(good_orders, "order_id", "left")
df = df.join(bad_orders, "order_id", "left")

no_order = col("good_order").isNull() & col("bad_order").isNull()
waiting = no_order & (col("change_time") > current_timestamp() - expr("INTERVAL 15 MINUTES"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Bad Records

# COMMAND ----------

df = df.withColumn("rule_id",
        when(~col("op").isin("c", "u"), 33)
        .when(col("distance_km") < 0, 18)
        .when(col("bad_order").isNotNull(), 32)
        .when(no_order & ~waiting, 21))

df = df.withColumn("reason",
        when(col("rule_id") == 33, "unexpected operation")
        .when(col("rule_id") == 18, "negative distance")
        .when(col("rule_id") == 32, "order is in quarantine")
        .when(col("rule_id") == 21, "order not found"))

quarantine = df.filter(col("rule_id").isNotNull()).drop("good_order").drop("bad_order").drop("order_customer_id").withColumn("status", lit("manual review"))
pending = df.filter(col("rule_id").isNull() & col("good_order").isNull()).drop("rule_id", "reason", "good_order", "bad_order", "order_customer_id")
history = df.filter(col("rule_id").isNull() & col("good_order").isNotNull()).drop("rule_id", "reason", "good_order", "bad_order", "order_customer_id")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Keeping the latest state

# COMMAND ----------

newest = Window.partitionBy("order_id").orderBy(col("binlog_file").desc(), col("binlog_pos").desc(), col("binlog_row").desc())

latest = history.withColumn("n", row_number().over(newest)).filter(col("n") == 1).drop("n", "op")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(history.count())
print(latest.count())
print(pending.count())
print(quarantine.count())
display(quarantine.groupBy("rule_id", "reason").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Silver Layer

# COMMAND ----------

history.write.mode("overwrite").parquet(base + "/silver/streaming/delivery_performance/history")
latest.write.mode("overwrite").parquet(base + "/silver/streaming/delivery_performance/latest")
pending.write.mode("overwrite").parquet(base + "/silver/streaming/delivery_performance/pending")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Quarantine

# COMMAND ----------

quarantine.write.mode("overwrite").parquet(base + "/quarantine/streaming/delivery_performance")
