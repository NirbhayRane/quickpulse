# Databricks notebook source
# MAGIC %md
# MAGIC # Marketing performance (live)
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Bronze | [`s3://quickpulse-datalake/bronze/streaming/marketing_performance/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=bronze/streaming/marketing_performance/) |
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/streaming/marketing_performance/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/streaming/marketing_performance/) |
# MAGIC | Quarantine | [`s3://quickpulse-datalake/quarantine/streaming/marketing_performance/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=quarantine/streaming/marketing_performance/) |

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
after STRUCT<campaign_id: INT, campaign_name: STRING, date: INT, target_audience: STRING, channel: STRING, impressions: INT, clicks: INT, conversions: INT, spend: STRING, revenue_generated: STRING, roas: STRING>,
source STRUCT<file: STRING, pos: BIGINT, row: INT>
"""

# COMMAND ----------

new = spark.readStream.format("cloudFiles").option("cloudFiles.format", "json").schema(schema).load(base + "/bronze/streaming/marketing_performance/")

(new.writeStream.format("parquet")
    .option("checkpointLocation", base + "/silver/streaming/_checkpoints/marketing_performance")
    .trigger(availableNow=True)
    .start(base + "/silver/streaming/marketing_performance/events")
    .awaitTermination())

events = spark.read.parquet(base + "/silver/streaming/marketing_performance/events")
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
# MAGIC ### Converting date and amounts

# COMMAND ----------

df = df.withColumn("date", date_from_unix_date(col("date")))
df = df.withColumn("channel", trim(col("channel")))
df = df.withColumn("spend", col("spend").cast("double"))
df = df.withColumn("revenue_generated", col("revenue_generated").cast("double"))
df = df.withColumn("roas", col("roas").cast("double"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Filling missing return on ad spend

# COMMAND ----------

df = df.withColumn("roas", coalesce(col("roas"), round(col("revenue_generated") / col("spend"), 2)))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Bad Records

# COMMAND ----------

df = df.withColumn("rule_id",
        when(~col("op").isin("c", "u"), 33)
        .when(col("clicks") > col("impressions"), 31))

df = df.withColumn("reason",
        when(col("rule_id") == 33, "unexpected operation")
        .when(col("rule_id") == 31, "clicks above impressions"))

quarantine = df.filter(col("rule_id").isNotNull()).withColumn("status", lit("manual review"))
history = df.filter(col("rule_id").isNull()).drop("rule_id", "reason")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Keeping the latest state

# COMMAND ----------

newest = Window.partitionBy("campaign_id").orderBy(col("binlog_file").desc(), col("binlog_pos").desc(), col("binlog_row").desc())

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

history.write.mode("overwrite").parquet(base + "/silver/streaming/marketing_performance/history")
latest.write.mode("overwrite").parquet(base + "/silver/streaming/marketing_performance/latest")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Quarantine

# COMMAND ----------

quarantine.write.mode("overwrite").parquet(base + "/quarantine/streaming/marketing_performance")
