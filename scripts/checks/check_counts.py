# Databricks notebook source
# MAGIC %md
# MAGIC # Check counts

# COMMAND ----------

base = "s3://quickpulse-datalake"

def rows(path):
    return spark.read.parquet(f"{base}/{path}").count()

problems = []

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze (without duplicates) = Silver + Quarantine

# COMMAND ----------

tables = ["customers", "products", "orders", "order_items", "delivery_performance",
          "customer_feedback", "inventory", "inventory_monthly", "marketing_performance"]

for t in tables:
    bronze = spark.read.format("csv").option("header", True).option("inferSchema", True).load(f"{base}/bronze/historical/{t}.csv").dropDuplicates().count()
    silver = rows(f"silver/historical/{t}")
    bad = 0 if t == "customers" else rows(f"quarantine/historical/{t}")
    print(t, bronze, silver, bad)
    if bronze != silver + bad:
        problems.append(f"{t}: bronze {bronze} != silver {silver} + quarantine {bad}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold = Silver + recovered

# COMMAND ----------

unknown_products = spark.read.parquet(f"{base}/quarantine/historical/products").filter("rule_id = 6").count()

expected = {
    "dimensions/dim_customer": rows("silver/historical/customers"),
    "dimensions/dim_product": rows("silver/historical/products") + rows("silver/historical/recovered/products") + unknown_products,
    "fact/fact_orders": rows("silver/historical/orders") + rows("silver/historical/recovered/orders"),
    "fact/fact_order_items": rows("silver/historical/order_items") + rows("silver/historical/recovered/order_items"),
    "fact/fact_feedback": rows("silver/historical/customer_feedback") + rows("silver/historical/recovered/customer_feedback"),
    "fact/fact_inventory": rows("silver/historical/inventory"),
    "fact/fact_inventory_monthly": rows("silver/historical/inventory_monthly"),
    "fact/fact_marketing": rows("silver/historical/marketing_performance"),
}

for path, count in expected.items():
    gold = rows(f"staging/{path}")
    print(path, gold, count)
    if gold != count:
        problems.append(f"{path}: {gold} != {count}")

# COMMAND ----------

if problems:
    raise Exception("Count check failed: " + "; ".join(problems))
print("All counts match")
