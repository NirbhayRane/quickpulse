# Databricks notebook source
# MAGIC %md
# MAGIC # Orders
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Bronze | [`s3://quickpulse-datalake/bronze/historical/orders.csv`](https://s3.console.aws.amazon.com/s3/object/quickpulse-datalake?region=ap-south-1&prefix=bronze/historical/orders.csv) |
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/historical/orders/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/historical/orders/) |
# MAGIC | Quarantine | [`s3://quickpulse-datalake/quarantine/historical/orders/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=quarantine/historical/orders/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read file

# COMMAND ----------

from pyspark.sql.functions import *

path = "s3://quickpulse-datalake/bronze/historical/orders.csv"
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
# MAGIC ### Fixing order date

# COMMAND ----------

df = df.withColumn("order_date",
        coalesce(expr("try_to_timestamp(order_date, 'yyyy-MM-dd HH:mm:ss')"),
                 expr("try_to_timestamp(order_date, 'dd/MM/yyyy HH:mm:ss')")))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cleaning payment method

# COMMAND ----------

df = df.withColumn("payment_method",
        when(upper(trim(col("payment_method"))) == "UPI", "UPI")
        .otherwise(initcap(trim(col("payment_method")))))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Missing total and negative total --> Checking with order items

# COMMAND ----------

items = spark.read.format("csv").option("header", True).option("inferSchema", True).load("s3://quickpulse-datalake/bronze/historical/order_items.csv")
items = items.dropDuplicates()

products = spark.read.format("csv").option("header", True).option("inferSchema", True).load("s3://quickpulse-datalake/bronze/historical/products.csv")
products = products.select("product_id").distinct().withColumn("known", lit(1))

items = items.join(products, "product_id", "left")
items = items.withColumn("bad_item",
        when(col("known").isNull() | col("unit_price").isNull() | col("quantity").isNull() | (col("quantity") <= 0), 1)
        .otherwise(0))

totals = items.groupBy("order_id").agg(
        round(sum(col("quantity") * col("unit_price")), 2).alias("items_total"),
        sum("bad_item").alias("bad_items"))

df = df.join(totals, "order_id", "left")

df = df.withColumn("new_total",
        when(col("order_total").isNull(), when(col("bad_items") == 0, col("items_total")))
        .when(col("order_total") < 0, when(col("items_total") == abs(col("order_total")), abs(col("order_total"))))
        .otherwise(col("order_total")))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Bad Records --> Missing customer and total that cannot be proved

# COMMAND ----------

bad = col("customer_id").isNull() | col("new_total").isNull()

quarantine = df.filter(bad).drop("new_total", "items_total", "bad_items")
quarantine = quarantine.withColumn("rule_id", when(col("customer_id").isNull(), 11).otherwise(10))
quarantine = quarantine.withColumn("reason",
        when(col("customer_id").isNull(), "missing customer_id")
        .when(col("order_total").isNull(), "missing total cannot be computed")
        .otherwise("negative total does not match items"))

df = df.filter(col("customer_id").isNotNull() & col("new_total").isNotNull())
df = df.withColumn("order_total", col("new_total")).drop("new_total", "items_total", "bad_items")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(df.count())
print(quarantine.count())
print(df.filter(col("order_date").isNull()).count())
print(df.filter(col("order_total") <= 0).count())
display(df.select("payment_method").distinct())
display(quarantine.groupBy("rule_id", "reason").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Silver Layer

# COMMAND ----------

df.write.mode("overwrite").parquet("s3://quickpulse-datalake/silver/historical/orders")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Quarantine

# COMMAND ----------

quarantine.write.mode("overwrite").parquet("s3://quickpulse-datalake/quarantine/historical/orders")
