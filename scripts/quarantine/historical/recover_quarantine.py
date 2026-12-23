# Databricks notebook source
# MAGIC %md
# MAGIC # Recovery
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Quarantine (input) | [`s3://quickpulse-datalake/quarantine/historical/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=quarantine/historical/) |
# MAGIC | Recovered rows | [`s3://quickpulse-datalake/silver/historical/recovered/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/historical/recovered/) |
# MAGIC | Recovery log | [`s3://quickpulse-datalake/quarantine/historical/recovery_log/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=quarantine/historical/recovery_log/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read files

# COMMAND ----------

from pyspark.sql.functions import *

base = "s3://quickpulse-datalake"

customers = spark.read.parquet(base + "/silver/historical/customers")
silver_orders = spark.read.parquet(base + "/silver/historical/orders")
silver_items = spark.read.parquet(base + "/silver/historical/order_items")

bad_products = spark.read.parquet(base + "/quarantine/historical/products")
bad_orders = spark.read.parquet(base + "/quarantine/historical/orders")
bad_items = spark.read.parquet(base + "/quarantine/historical/order_items")
bad_delivery = spark.read.parquet(base + "/quarantine/historical/delivery_performance")
bad_feedback = spark.read.parquet(base + "/quarantine/historical/customer_feedback")

products = spark.read.format("csv").option("header", True).option("inferSchema", True).load(base + "/bronze/historical/products.csv")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Recovery

# COMMAND ----------

# MAGIC %md
# MAGIC ### Negative price --> Usual price from order items

# COMMAND ----------

usual_price = silver_items.groupBy("product_id").agg(mode("unit_price").alias("usual_price"))

recovered_products = bad_products.filter((col("rule_id") == 7) & col("brand").isNotNull())
recovered_products = recovered_products.join(usual_price, "product_id")
recovered_products = recovered_products.withColumn("price", col("usual_price"))
recovered_products = recovered_products.select(spark.read.parquet(base + "/silver/historical/products").columns)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Missing customer --> Taking it from feedback

# COMMAND ----------

feedback_customer = bad_feedback.filter(col("customer_id").isNotNull())
feedback_customer = feedback_customer.select("order_id", col("customer_id").alias("feedback_customer_id")).dropDuplicates(["order_id"])

recovered_orders = bad_orders.filter(col("rule_id") == 11).join(feedback_customer, "order_id")
recovered_orders = recovered_orders.withColumn("customer_id", col("feedback_customer_id"))
recovered_orders = recovered_orders.join(customers.select("customer_id"), "customer_id", "left_semi")
recovered_orders = recovered_orders.filter(col("order_total") > 0).select(silver_orders.columns)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Negative quantity and missing price --> Checking with the order total

# COMMAND ----------

good_orders = silver_orders.select("order_id", "order_total").unionByName(recovered_orders.select("order_id", "order_total"))

list_price = products.filter(col("price") > 0).select("product_id", col("price").alias("list_price")).dropDuplicates(["product_id"])

all_items = silver_items.withColumn("rule_id", lit(None).cast("int"))
all_items = all_items.unionByName(bad_items.select("order_id", "product_id", "quantity", "unit_price", "rule_id"))
all_items = all_items.join(list_price, "product_id", "left")
all_items = all_items.withColumn("new_quantity", when(col("rule_id") == 13, abs(col("quantity"))).otherwise(col("quantity")))
all_items = all_items.withColumn("new_price", coalesce(col("unit_price"), col("list_price")))

totals = all_items.groupBy("order_id").agg(round(sum(col("new_quantity") * col("new_price")), 2).alias("items_total"))

checked = all_items.join(good_orders, "order_id").join(totals, "order_id")

proved = col("rule_id").isin(13, 14) & (col("items_total") == round(col("order_total"), 2))
released = col("rule_id") == 32

recovered_items = checked.filter(proved | released)
recovered_items = recovered_items.select("order_id", "product_id", col("new_quantity").alias("quantity"), col("new_price").alias("unit_price"), "rule_id")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Recovered orders --> Releasing delivery and feedback

# COMMAND ----------

released_orders = recovered_orders.select("order_id", col("customer_id").alias("order_customer_id"))

recovered_delivery = bad_delivery.filter(col("rule_id") == 32).join(released_orders, "order_id", "left_semi")
recovered_delivery = recovered_delivery.select(spark.read.parquet(base + "/silver/historical/delivery_performance").columns)

recovered_feedback = bad_feedback.filter(col("rule_id") == 32).join(released_orders, "order_id")
recovered_feedback = recovered_feedback.withColumn("customer_id", coalesce(col("customer_id"), col("order_customer_id")))
recovered_feedback = recovered_feedback.select(spark.read.parquet(base + "/silver/historical/customer_feedback").columns)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Recovery log

# COMMAND ----------

log_products = bad_products.select(lit("products").alias("table_name"), col("product_id").cast("string").alias("record_key"), "rule_id")
log_products = log_products.join(recovered_products.select(col("product_id").cast("string").alias("record_key"), lit("recovered").alias("status")), "record_key", "left")

log_orders = bad_orders.select(lit("orders").alias("table_name"), col("order_id").cast("string").alias("record_key"), "rule_id")
log_orders = log_orders.join(recovered_orders.select(col("order_id").cast("string").alias("record_key"), lit("recovered").alias("status")), "record_key", "left")

log_items = bad_items.select(lit("order_items").alias("table_name"), concat_ws("-", "order_id", "product_id").alias("record_key"), "rule_id")
log_items = log_items.join(recovered_items.filter(col("rule_id").isNotNull()).select(concat_ws("-", "order_id", "product_id").alias("record_key"), lit("recovered").alias("status")).dropDuplicates(), "record_key", "left")

log_delivery = bad_delivery.select(lit("delivery_performance").alias("table_name"), col("order_id").cast("string").alias("record_key"), "rule_id")
log_delivery = log_delivery.join(recovered_delivery.select(col("order_id").cast("string").alias("record_key"), lit("recovered").alias("status")), "record_key", "left")

log_feedback = bad_feedback.select(lit("customer_feedback").alias("table_name"), col("feedback_id").cast("string").alias("record_key"), "rule_id")
log_feedback = log_feedback.join(recovered_feedback.select(col("feedback_id").cast("string").alias("record_key"), lit("recovered").alias("status")), "record_key", "left")

log = log_products.unionByName(log_orders).unionByName(log_items).unionByName(log_delivery).unionByName(log_feedback)
log = log.withColumn("status", coalesce(col("status"), lit("manual review")))
log = log.withColumn("method",
        when((col("status") == "recovered") & (col("rule_id") == 7), "usual price from order items")
        .when((col("status") == "recovered") & (col("rule_id") == 11), "customer from feedback")
        .when((col("status") == "recovered") & (col("rule_id") == 13), "sign flipped, items match order total")
        .when((col("status") == "recovered") & (col("rule_id") == 14), "list price, items match order total")
        .when((col("status") == "recovered") & (col("rule_id") == 32), "order recovered"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(recovered_products.count())
print(recovered_orders.count())
print(recovered_items.count())
print(recovered_delivery.count())
print(recovered_feedback.count())
display(log.groupBy("table_name", "rule_id", "status").count().orderBy("table_name", "rule_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Silver Layer

# COMMAND ----------

recovered_products.write.mode("overwrite").parquet(base + "/silver/historical/recovered/products")
recovered_orders.write.mode("overwrite").parquet(base + "/silver/historical/recovered/orders")
recovered_items.drop("rule_id").write.mode("overwrite").parquet(base + "/silver/historical/recovered/order_items")
recovered_delivery.write.mode("overwrite").parquet(base + "/silver/historical/recovered/delivery_performance")
recovered_feedback.write.mode("overwrite").parquet(base + "/silver/historical/recovered/customer_feedback")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing recovery log

# COMMAND ----------

log.write.mode("overwrite").parquet(base + "/quarantine/historical/recovery_log")
