# Databricks notebook source
from pyspark.sql.functions import col, row_number, coalesce, lit
from pyspark.sql.window import Window

# COMMAND ----------

df_product = spark.table("silver_product")
df_category = spark.table("silver_product_category")

# COMMAND ----------

# ProductSubcategoryID does not directly map to ProductCategoryID
# (AdventureWorks has a ProductSubcategory bridge table not present in this dataset).
# Left join kept for partial mapping; unmatched → "Uncategorized".
df_joined = df_product.alias("p").join(
    df_category.alias("c"),
    col("p.product_subcategory_id") == col("c.product_category_id"),
    "left"
)

# COMMAND ----------

# Surrogate key across all versions (each version gets a unique key)
window_spec = Window.orderBy("product_id", "effective_start_date")

df_dim_product = df_joined.select(
    row_number().over(window_spec).alias("product_key"),
    col("product_id"),
    col("product_name"),
    col("product_number"),
    col("color"),
    col("standard_cost"),
    col("list_price"),
    col("profit_margin"),
    col("size"),
    col("weight"),
    col("product_line"),
    col("product_class"),
    col("style"),
    col("product_subcategory_id"),
    coalesce(col("c.category_name"), lit("Uncategorized")).alias("category_name"),
    col("sell_start_date"),
    col("sell_end_date"),
    col("discontinued_date"),
    col("is_active"),
    col("p.effective_start_date"),
    col("p.effective_end_date"),
    col("p.is_current")
)

# COMMAND ----------

df_dim_product.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("gold_dim_product")

print(f"✅ dim_product processed. Count: {df_dim_product.count()}")
print(f"   Current: {df_dim_product.filter('is_current = true').count()}")
print(f"   Historical: {df_dim_product.filter('is_current = false').count()}")
display(df_dim_product.limit(10))

# COMMAND ----------
