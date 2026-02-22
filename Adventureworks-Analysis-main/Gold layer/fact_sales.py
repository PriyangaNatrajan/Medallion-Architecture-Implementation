# Databricks notebook source
from pyspark.sql.functions import (
    col, row_number, date_format, round as spark_round
)
from pyspark.sql.window import Window

# COMMAND ----------

df_header = spark.table("silver_sales_order_header")
df_detail = spark.table("silver_sales_order_detail")

# Join only with current dimension records (latest version of each entity)
df_dim_customer = spark.table("gold_dim_customer").filter("is_current = true")
df_dim_product = spark.table("gold_dim_product").filter("is_current = true")
df_dim_date = spark.table("gold_dim_date")

# COMMAND ----------

df_sales = df_detail.alias("d").join(
    df_header.alias("h"),
    col("d.sales_order_id") == col("h.sales_order_id"),
    "inner"
)

# COMMAND ----------

df_fact = df_sales \
    .join(df_dim_customer.alias("c"), col("h.customer_id") == col("c.customer_id"), "left") \
    .join(df_dim_product.alias("p"), col("d.product_id") == col("p.product_id"), "left") \
    .join(df_dim_date.alias("dt"), date_format(col("h.order_date"), "yyyyMMdd").cast("int") == col("dt.date_key"), "left")

# COMMAND ----------

window_spec = Window.orderBy("d.sales_order_id", "d.sales_order_detail_id")

df_fact_sales = df_fact.select(
    row_number().over(window_spec).alias("sales_key"),

    date_format(col("h.order_date"), "yyyyMMdd").cast("int").alias("order_date_key"),
    col("c.customer_key"),
    col("p.product_key"),

    col("d.sales_order_id"),
    col("d.sales_order_detail_id"),
    col("h.sales_order_number"),
    col("h.order_date"),
    col("h.due_date"),
    col("h.ship_date"),
    col("h.status").alias("order_status"),
    col("h.status_label"),
    col("h.online_order_flag"),
    col("h.order_channel"),
    col("h.territory_id"),
    col("h.sales_person_id"),
    col("h.order_to_ship_days"),

    col("d.order_qty"),
    col("d.unit_price"),
    col("d.unit_price_discount"),
    col("d.line_total"),
    col("d.discount_amount"),
    spark_round(col("d.unit_price") * (1 - col("d.unit_price_discount")), 4).alias("net_unit_price"),

    col("h.sub_total"),
    col("h.tax_amt"),
    col("h.freight"),
    col("h.total_due")
)

# COMMAND ----------

df_fact_sales.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("gold_fact_sales")

print(f"✅ fact_sales processed. Count: {df_fact_sales.count()}")
display(df_fact_sales.limit(10))

# COMMAND ----------
