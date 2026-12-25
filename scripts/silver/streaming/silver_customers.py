# Databricks notebook source
# MAGIC %md
# MAGIC # Customers (live)
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Bronze | [`s3://quickpulse-datalake/bronze/streaming/customers/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=bronze/streaming/customers/) |
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/streaming/customers/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/streaming/customers/) |
# MAGIC | Quarantine | [`s3://quickpulse-datalake/quarantine/streaming/customers/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=quarantine/streaming/customers/) |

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
after STRUCT<customer_id: INT, customer_name: STRING, email: STRING, phone: STRING, address: STRING, area: STRING, pincode: INT, registration_date: INT, customer_segment: STRING>,
source STRUCT<file: STRING, pos: BIGINT, row: INT>
"""

# COMMAND ----------

new = spark.readStream.format("cloudFiles").option("cloudFiles.format", "json").schema(schema).load(base + "/bronze/streaming/customers/")

(new.writeStream.format("parquet")
    .option("checkpointLocation", base + "/silver/streaming/_checkpoints/customers")
    .trigger(availableNow=True)
    .start(base + "/silver/streaming/customers/events")
    .awaitTermination())

events = spark.read.parquet(base + "/silver/streaming/customers/events")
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
# MAGIC ### Cleaning name and email

# COMMAND ----------

df = df.withColumn("customer_name", initcap(trim(col("customer_name"))))
df = df.withColumn("email", lower(trim(col("email"))))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Converting the date

# COMMAND ----------

df = df.withColumn("registration_date", date_from_unix_date(col("registration_date")))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Missing Records --> Flagging missing phone

# COMMAND ----------

df = df.withColumn("phone_missing", col("phone").isNull())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Bad Records

# COMMAND ----------

df = df.withColumn("rule_id",
        when(~col("op").isin("c", "u"), 33)
        .when(col("customer_id").isNull(), 11))

df = df.withColumn("reason",
        when(col("rule_id") == 33, "unexpected operation")
        .when(col("rule_id") == 11, "missing customer_id"))

quarantine = df.filter(col("rule_id").isNotNull()).withColumn("status", lit("manual review"))
history = df.filter(col("rule_id").isNull()).drop("rule_id", "reason")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Keeping the latest state

# COMMAND ----------

newest = Window.partitionBy("customer_id").orderBy(col("binlog_file").desc(), col("binlog_pos").desc(), col("binlog_row").desc())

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

history.write.mode("overwrite").parquet(base + "/silver/streaming/customers/history")
latest.write.mode("overwrite").parquet(base + "/silver/streaming/customers/latest")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Quarantine

# COMMAND ----------

quarantine.write.mode("overwrite").parquet(base + "/quarantine/streaming/customers")
