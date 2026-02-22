# Databricks notebook source
from pyspark.sql.functions import col, when, round as spark_round, abs as spark_abs
from pyspark.sql.types import IntegerType, DoubleType

# COMMAND ----------

bronze_path = "/Volumes/workspace/default/medallion/bronze/sales_order_detail/"

# COMMAND ----------

df_bronze = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(bronze_path)

# COMMAND ----------

df_silver = df_bronze.select(
    col("SalesOrderID").cast(IntegerType()).alias("sales_order_id"),
    col("SalesOrderDetailID").cast(IntegerType()).alias("sales_order_detail_id"),
    col("OrderQty").cast(IntegerType()).alias("order_qty"),
    col("ProductID").cast(IntegerType()).alias("product_id"),
    col("SpecialOfferID").cast(IntegerType()).alias("special_offer_id"),
    col("UnitPrice").cast(DoubleType()).alias("unit_price"),
    col("UnitPriceDiscount").cast(DoubleType()).alias("unit_price_discount"),
    col("LineTotal").cast(DoubleType()).alias("line_total")
)

# COMMAND ----------

# Filter: foreign keys must not be null
df_silver = df_silver.filter(
    (col("sales_order_id").isNotNull()) &
    (col("sales_order_detail_id").isNotNull()) &
    (col("product_id").isNotNull())
)

# COMMAND ----------

# Filter: quantity must be positive
df_silver = df_silver.filter(col("order_qty") > 0)

# COMMAND ----------

# Filter: unit_price must be non-negative
df_silver = df_silver.filter(col("unit_price") >= 0)

# COMMAND ----------

# Filter: discount must be between 0 and 1 (0% to 100%)
df_silver = df_silver.withColumn(
    "unit_price_discount",
    when(col("unit_price_discount") < 0, 0.0)
    .when(col("unit_price_discount") > 1, 1.0)
    .otherwise(col("unit_price_discount"))
)

# COMMAND ----------

# Recalculate line_total to ensure consistency: qty * price * (1 - discount)
df_silver = df_silver.withColumn(
    "calculated_line_total",
    spark_round(col("order_qty") * col("unit_price") * (1 - col("unit_price_discount")), 4)
)

# Use source line_total if within 1 cent tolerance, else use recalculated value
df_silver = df_silver.withColumn(
    "line_total",
    when(
        spark_abs(col("line_total") - col("calculated_line_total")) <= 0.01,
        col("line_total")
    ).otherwise(col("calculated_line_total"))
).drop("calculated_line_total")

# COMMAND ----------

# Derived: net_amount after discount
df_silver = df_silver.withColumn(
    "discount_amount",
    spark_round(col("order_qty") * col("unit_price") * col("unit_price_discount"), 4)
)

# COMMAND ----------

# Deduplicate on composite primary key
df_silver = df_silver.dropDuplicates(["sales_order_id", "sales_order_detail_id"])

# COMMAND ----------

df_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("silver_sales_order_detail")

print(f"✅ Sales Order Detail processed. Count: {df_silver.count()}")
display(df_silver.limit(10))

# COMMAND ----------
