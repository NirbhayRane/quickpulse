# Databricks notebook source
# MAGIC %md
# MAGIC # Order items
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Bronze | [`s3://quickpulse-datalake/bronze/historical/order_items.csv`](https://s3.console.aws.amazon.com/s3/object/quickpulse-datalake?region=ap-south-1&prefix=bronze/historical/order_items.csv) |
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/historical/order_items/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/historical/order_items/) |
# MAGIC | Quarantine | [`s3://quickpulse-datalake/quarantine/historical/order_items/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=quarantine/historical/order_items/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read file

# COMMAND ----------

from pyspark.sql.functions import *

path = "s3://quickpulse-datalake/bronze/historical/order_items.csv"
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
# MAGIC ### Checking product and order

# COMMAND ----------

products = spark.read.format("csv").option("header", True).option("inferSchema", True).load("s3://quickpulse-datalake/bronze/historical/products.csv")
products = products.select("product_id").distinct().withColumn("known_product", lit(1))

bad_orders = spark.read.parquet("s3://quickpulse-datalake/quarantine/historical/orders")
bad_orders = bad_orders.select("order_id").distinct().withColumn("bad_order", lit(1))

df = df.join(products, "product_id", "left")
df = df.join(bad_orders, "order_id", "left")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Bad Records --> Unknown product, negative quantity, missing price and bad orders

# COMMAND ----------

unknown_product = col("known_product").isNull()
bad_quantity = col("quantity").isNull() | (col("quantity") <= 0)
missing_price = col("unit_price").isNull()
bad_order = col("bad_order").isNotNull()

df = df.withColumn("rule_id",
        when(unknown_product, 12)
        .when(bad_quantity, 13)
        .when(missing_price, 14)
        .when(bad_order, 32))

df = df.withColumn("reason",
        when(col("rule_id") == 12, "unknown product")
        .when(col("rule_id") == 13, "negative quantity")
        .when(col("rule_id") == 14, "missing unit price")
        .when(col("rule_id") == 32, "order is in quarantine"))

quarantine = df.filter(col("rule_id").isNotNull())
quarantine = quarantine.select("order_id", "product_id", "quantity", "unit_price", "rule_id", "reason")

df = df.filter(col("rule_id").isNull())
df = df.select("order_id", "product_id", "quantity", "unit_price")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(df.count())
print(quarantine.count())
display(quarantine.groupBy("rule_id", "reason").count().orderBy("rule_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Silver Layer

# COMMAND ----------

df.write.mode("overwrite").parquet("s3://quickpulse-datalake/silver/historical/order_items")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Quarantine

# COMMAND ----------

quarantine.write.mode("overwrite").parquet("s3://quickpulse-datalake/quarantine/historical/order_items")
