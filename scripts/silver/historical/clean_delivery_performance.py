# Databricks notebook source
# MAGIC %md
# MAGIC # Delivery performance
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Bronze | [`s3://quickpulse-datalake/bronze/historical/delivery_performance.csv`](https://s3.console.aws.amazon.com/s3/object/quickpulse-datalake?region=ap-south-1&prefix=bronze/historical/delivery_performance.csv) |
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/historical/delivery_performance/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/historical/delivery_performance/) |
# MAGIC | Quarantine | [`s3://quickpulse-datalake/quarantine/historical/delivery_performance/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=quarantine/historical/delivery_performance/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read file

# COMMAND ----------

from pyspark.sql.functions import *

path = "s3://quickpulse-datalake/bronze/historical/delivery_performance.csv"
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
# MAGIC ### Fixing actual delivery time

# COMMAND ----------

df = df.withColumn("actual_time",
        coalesce(expr("try_to_timestamp(actual_time, 'yyyy-MM-dd HH:mm:ss')"),
                 expr("try_to_timestamp(actual_time, 'dd/MM/yyyy HH:mm:ss')")))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cleaning delivery status

# COMMAND ----------

df = df.withColumn("delivery_status", initcap(trim(col("delivery_status"))))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Missing delivery partner --> Taking it from orders

# COMMAND ----------

orders = spark.read.format("csv").option("header", True).option("inferSchema", True).load("s3://quickpulse-datalake/bronze/historical/orders.csv")
orders = orders.select("order_id", col("delivery_partner_id").alias("order_partner_id")).dropDuplicates()

df = df.join(orders, "order_id", "left")
df = df.withColumn("delivery_partner_id", coalesce(col("delivery_partner_id"), col("order_partner_id")))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Bad Records --> Negative distance and bad orders

# COMMAND ----------

bad_orders = spark.read.parquet("s3://quickpulse-datalake/quarantine/historical/orders")
bad_orders = bad_orders.select("order_id").distinct().withColumn("bad_order", lit(1))

df = df.join(bad_orders, "order_id", "left")

df = df.withColumn("rule_id",
        when(col("distance_km") < 0, 18)
        .when(col("bad_order").isNotNull(), 32))

df = df.withColumn("reason",
        when(col("rule_id") == 18, "negative distance")
        .when(col("rule_id") == 32, "order is in quarantine"))

quarantine = df.filter(col("rule_id").isNotNull()).select(columns + ["rule_id", "reason"])
df = df.filter(col("rule_id").isNull()).select(columns)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(df.count())
print(quarantine.count())
print(df.filter(col("actual_time").isNull()).count())
print(df.filter(col("delivery_partner_id").isNull()).count())
display(df.select("delivery_status").distinct())
display(quarantine.groupBy("rule_id", "reason").count().orderBy("rule_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Silver Layer

# COMMAND ----------

df.write.mode("overwrite").parquet("s3://quickpulse-datalake/silver/historical/delivery_performance")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Quarantine

# COMMAND ----------

quarantine.write.mode("overwrite").parquet("s3://quickpulse-datalake/quarantine/historical/delivery_performance")
