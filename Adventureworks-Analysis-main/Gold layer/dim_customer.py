# Databricks notebook source
from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window

# COMMAND ----------

df_silver_customer = spark.table("silver_customer")

# COMMAND ----------

# Surrogate key across all versions (each version gets a unique key)
window_spec = Window.orderBy("customer_id", "effective_start_date")

df_dim_customer = df_silver_customer.select(
    row_number().over(window_spec).alias("customer_key"),
    col("customer_id"),
    col("person_id"),
    col("store_id"),
    col("territory_id"),
    col("account_number"),
    col("customer_type"),
    col("effective_start_date"),
    col("effective_end_date"),
    col("is_current")
)

# COMMAND ----------

df_dim_customer.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("gold_dim_customer")

print(f"✅ dim_customer processed. Count: {df_dim_customer.count()}")
print(f"   Current: {df_dim_customer.filter('is_current = true').count()}")
print(f"   Historical: {df_dim_customer.filter('is_current = false').count()}")
display(df_dim_customer.limit(10))

# COMMAND ----------

df_gold_customer = spark.table("gold_dim_customer")

df_gold_customer.coalesce(1).write \
    .format("csv") \
    .option("header", "true") \
    .mode("overwrite") \
    .save("/Volumes/workspace/default/medallion/gold/gold_dim_customer")

print("✅ gold_dim_customer exported as CSV to /Volumes/workspace/default/medallion/gold/gold_dim_customer")

# COMMAND ----------
