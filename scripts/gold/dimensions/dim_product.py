# Databricks notebook source
# MAGIC %md
# MAGIC # dim_product
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/historical/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/historical/) |
# MAGIC | Staging | [`s3://quickpulse-datalake/staging/dimensions/dim_product/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=staging/dimensions/dim_product/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read files

# COMMAND ----------

base = "s3://quickpulse-datalake"

spark.read.parquet(base + "/silver/historical/products").createOrReplaceTempView("products")
spark.read.parquet(base + "/silver/historical/recovered/products").createOrReplaceTempView("recovered_products")
spark.read.parquet(base + "/quarantine/historical/products").createOrReplaceTempView("quarantine_products")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Building the table --> Missing brand shown as Unknown

# COMMAND ----------

dim_product = spark.sql("""
    SELECT product_id, product_name, category, brand, price, mrp, margin_percentage
    FROM products

    UNION ALL

    SELECT product_id, product_name, category, brand, price, mrp, margin_percentage
    FROM recovered_products

    UNION ALL

    SELECT product_id, product_name, category, 'Unknown' AS brand, price, mrp, margin_percentage
    FROM quarantine_products
    WHERE rule_id = 6
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(dim_product.count())
print(dim_product.select("product_id").distinct().count())
print(dim_product.filter("price <= 0").count())
display(dim_product.filter("brand = 'Unknown'"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Staging

# COMMAND ----------

dim_product.write.mode("overwrite").parquet(base + "/staging/dimensions/dim_product")
