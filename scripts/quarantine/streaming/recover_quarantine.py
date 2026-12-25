# Databricks notebook source
# MAGIC %md
# MAGIC # Recovery (live)
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Quarantine (input) | [`s3://quickpulse-datalake/quarantine/streaming/order_items/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=quarantine/streaming/order_items/) |
# MAGIC | Recovered rows | [`s3://quickpulse-datalake/silver/streaming/recovered/order_items/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/streaming/recovered/order_items/) |
# MAGIC | Recovery log | [`s3://quickpulse-datalake/quarantine/streaming/recovery_log/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=quarantine/streaming/recovery_log/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read files

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.window import Window

base = "s3://quickpulse-datalake"

items = spark.read.parquet(base + "/silver/streaming/order_items/latest")
bad_items = spark.read.parquet(base + "/quarantine/streaming/order_items")
orders = spark.read.parquet(base + "/silver/streaming/orders/latest").select("order_id", "order_total")

old_products = spark.read.parquet(base + "/staging/dimensions/dim_product").select("product_id", col("price").cast("double").alias("list_price"))
new_products = spark.read.parquet(base + "/silver/streaming/products/latest").select("product_id", col("price").alias("list_price"))
products = old_products.union(new_products).dropDuplicates(["product_id"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Recovery

# COMMAND ----------

# MAGIC %md
# MAGIC ### Negative quantity and missing price --> Checking with the order total

# COMMAND ----------

newest = Window.partitionBy("order_id", "product_id").orderBy(col("binlog_file").desc(), col("binlog_pos").desc(), col("binlog_row").desc())
bad_items = bad_items.withColumn("n", row_number().over(newest)).filter(col("n") == 1).drop("n")

columns = ["order_id", "product_id", "quantity", "unit_price", "rule_id"]
all_items = items.withColumn("rule_id", lit(None).cast("int")).select(columns)
all_items = all_items.unionByName(bad_items.select(columns))
all_items = all_items.join(products, "product_id", "left")
all_items = all_items.withColumn("new_quantity", when(col("rule_id") == 13, abs(col("quantity"))).otherwise(col("quantity")))
all_items = all_items.withColumn("new_price", coalesce(col("unit_price"), col("list_price")))

totals = all_items.groupBy("order_id").agg(round(sum(col("new_quantity") * col("new_price")), 2).alias("items_total"))

checked = all_items.join(orders, "order_id").join(totals, "order_id")
proved = col("rule_id").isin(13, 14) & (col("items_total") == round(col("order_total"), 2))

recovered = checked.filter(proved).select("order_id", "product_id", col("new_quantity").alias("quantity"), col("new_price").alias("unit_price"), "rule_id")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Recovery log

# COMMAND ----------

log = bad_items.select("order_id", "product_id", "rule_id")
log = log.join(recovered.select("order_id", "product_id", lit("recovered").alias("status")), ["order_id", "product_id"], "left")
log = log.withColumn("status", coalesce(col("status"), lit("manual review")))
log = log.withColumn("method",
        when((col("status") == "recovered") & (col("rule_id") == 13), "sign flipped, items match order total")
        .when((col("status") == "recovered") & (col("rule_id") == 14), "list price, items match order total"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(recovered.count())
display(log.groupBy("rule_id", "status").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Silver Layer

# COMMAND ----------

recovered.write.mode("overwrite").parquet(base + "/silver/streaming/recovered/order_items")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing recovery log

# COMMAND ----------

log.write.mode("overwrite").parquet(base + "/quarantine/streaming/recovery_log")
