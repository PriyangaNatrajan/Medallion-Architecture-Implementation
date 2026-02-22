# Databricks notebook source
from pyspark.sql.functions import col, trim, initcap
from pyspark.sql.types import IntegerType

# COMMAND ----------

bronze_path = "/Volumes/workspace/default/medallion/bronze/product_category"

# COMMAND ----------

df_bronze = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(bronze_path)

# COMMAND ----------

df_silver = df_bronze.select(
    col("ProductCategoryID").cast(IntegerType()).alias("product_category_id"),
    initcap(trim(col("Name"))).alias("category_name")
)

# COMMAND ----------

# Filter: PK not null, category_name not blank
df_silver = df_silver.filter(
    (col("product_category_id").isNotNull()) &
    (col("category_name").isNotNull()) & (trim(col("category_name")) != "")
)

# COMMAND ----------

# Deduplicate on primary key
df_silver = df_silver.dropDuplicates(["product_category_id"])

# COMMAND ----------

df_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("silver_product_category")

print(f"✅ Product Category processed. Count: {df_silver.count()}")
display(df_silver.limit(10))

# COMMAND ----------
