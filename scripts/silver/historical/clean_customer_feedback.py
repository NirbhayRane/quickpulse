# Databricks notebook source
# MAGIC %md
# MAGIC # Customer feedback
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Bronze | [`s3://quickpulse-datalake/bronze/historical/customer_feedback.csv`](https://s3.console.aws.amazon.com/s3/object/quickpulse-datalake?region=ap-south-1&prefix=bronze/historical/customer_feedback.csv) |
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/historical/customer_feedback/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/historical/customer_feedback/) |
# MAGIC | Quarantine | [`s3://quickpulse-datalake/quarantine/historical/customer_feedback/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=quarantine/historical/customer_feedback/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read file

# COMMAND ----------

from pyspark.sql.functions import *

path = "s3://quickpulse-datalake/bronze/historical/customer_feedback.csv"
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
# MAGIC ### Cleaning feedback category

# COMMAND ----------

df = df.withColumn("feedback_category", initcap(trim(col("feedback_category"))))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Missing customer --> Taking it from orders

# COMMAND ----------

orders = spark.read.format("csv").option("header", True).option("inferSchema", True).load("s3://quickpulse-datalake/bronze/historical/orders.csv")
orders = orders.select("order_id", col("customer_id").alias("order_customer_id")).dropDuplicates()
orders = orders.withColumn("known_order", lit(1))

df = df.join(orders, "order_id", "left")
df = df.withColumn("customer_id", coalesce(col("customer_id"), col("order_customer_id")))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Bad Records --> Unknown order, wrong rating and bad orders

# COMMAND ----------

bad_orders = spark.read.parquet("s3://quickpulse-datalake/quarantine/historical/orders")
bad_orders = bad_orders.select("order_id").distinct().withColumn("bad_order", lit(1))

df = df.join(bad_orders, "order_id", "left")

df = df.withColumn("rule_id",
        when(col("known_order").isNull(), 21)
        .when(col("rating").isNull() | ~col("rating").between(1, 5), 22)
        .when(col("bad_order").isNotNull(), 32))

df = df.withColumn("reason",
        when(col("rule_id") == 21, "order not found")
        .when(col("rule_id") == 22, "rating outside 1 to 5")
        .when(col("rule_id") == 32, "order is in quarantine"))

quarantine = df.filter(col("rule_id").isNotNull()).select(columns + ["rule_id", "reason"])
df = df.filter(col("rule_id").isNull()).select(columns)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(df.count())
print(quarantine.count())
print(df.filter(col("customer_id").isNull()).count())
display(df.select("feedback_category").distinct())
display(df.groupBy("rating").count().orderBy("rating"))
display(quarantine.groupBy("rule_id", "reason").count().orderBy("rule_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Silver Layer

# COMMAND ----------

df.write.mode("overwrite").parquet("s3://quickpulse-datalake/silver/historical/customer_feedback")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Quarantine

# COMMAND ----------

quarantine.write.mode("overwrite").parquet("s3://quickpulse-datalake/quarantine/historical/customer_feedback")
