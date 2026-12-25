# Databricks notebook source
# MAGIC %md
# MAGIC # dim_product (live)
# MAGIC
# MAGIC | Layer | Path |
# MAGIC |---|---|
# MAGIC | Silver | [`s3://quickpulse-datalake/silver/streaming/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=silver/streaming/) |
# MAGIC | Staging | [`s3://quickpulse-datalake/staging/streaming/dimensions/dim_product/`](https://s3.console.aws.amazon.com/s3/buckets/quickpulse-datalake?region=ap-south-1&prefix=staging/streaming/dimensions/dim_product/) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read files

# COMMAND ----------

base = "s3://quickpulse-datalake"

spark.read.parquet(base + "/silver/streaming/products/latest").createOrReplaceTempView("products")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Building the table --> New products

# COMMAND ----------

dim_product = spark.sql("""
    SELECT product_id, product_name, category, brand, price, mrp, margin_percentage
    FROM products
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Data

# COMMAND ----------

print(dim_product.count())
print(dim_product.select('product_id').distinct().count())
display(dim_product.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Writing to Staging

# COMMAND ----------

dim_product.write.mode("overwrite").parquet(base + "/staging/streaming/dimensions/dim_product")
