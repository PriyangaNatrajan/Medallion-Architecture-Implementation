# Databricks notebook source
from pyspark.sql.functions import (
    col, trim, to_timestamp, to_date, datediff, when
)
from pyspark.sql.types import IntegerType, DoubleType, BooleanType

# COMMAND ----------

bronze_path = "/Volumes/workspace/default/medallion/bronze/sales_order_header/"

# COMMAND ----------

df_bronze = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(bronze_path)

# COMMAND ----------

df_silver = df_bronze.select(
    col("SalesOrderID").cast(IntegerType()).alias("sales_order_id"),
    to_timestamp(col("OrderDate")).alias("order_date"),
    to_timestamp(col("DueDate")).alias("due_date"),
    to_timestamp(col("ShipDate")).alias("ship_date"),
    col("Status").cast(IntegerType()).alias("status"),
    col("OnlineOrderFlag").cast(BooleanType()).alias("online_order_flag"),
    trim(col("SalesOrderNumber")).alias("sales_order_number"),
    col("CustomerID").cast(IntegerType()).alias("customer_id"),
    col("SalesPersonID").cast(IntegerType()).alias("sales_person_id"),
    col("TerritoryID").cast(IntegerType()).alias("territory_id"),
    col("SubTotal").cast(DoubleType()).alias("sub_total"),
    col("TaxAmt").cast(DoubleType()).alias("tax_amt"),
    col("Freight").cast(DoubleType()).alias("freight"),
    col("TotalDue").cast(DoubleType()).alias("total_due")
)

# COMMAND ----------

# Filter: primary key and order_date must not be null
df_silver = df_silver.filter(
    (col("sales_order_id").isNotNull()) &
    (col("order_date").isNotNull()) &
    (col("customer_id").isNotNull())
)

# COMMAND ----------

# Filter: Status must be in valid AdventureWorks range (1=InProcess, 2=Approved, 3=Backordered, 4=Rejected, 5=Shipped, 6=Cancelled)
df_silver = df_silver.filter(col("status").between(1, 6))

# COMMAND ----------

# Filter: financial amounts must be non-negative
df_silver = df_silver.filter(
    (col("sub_total") >= 0) &
    (col("tax_amt") >= 0) &
    (col("freight") >= 0) &
    (col("total_due") >= 0)
)

# COMMAND ----------

# Derived: days between order and shipment
df_silver = df_silver.withColumn(
    "order_to_ship_days",
    when(
        col("ship_date").isNotNull(),
        datediff(to_date(col("ship_date")), to_date(col("order_date")))
    ).otherwise(None)
)

# COMMAND ----------

# Derived: order channel label from OnlineOrderFlag
df_silver = df_silver.withColumn(
    "order_channel",
    when(col("online_order_flag") == True, "Online").otherwise("Reseller")
)

# COMMAND ----------

# Derived: readable status label
df_silver = df_silver.withColumn(
    "status_label",
    when(col("status") == 1, "In Process")
    .when(col("status") == 2, "Approved")
    .when(col("status") == 3, "Backordered")
    .when(col("status") == 4, "Rejected")
    .when(col("status") == 5, "Shipped")
    .when(col("status") == 6, "Cancelled")
)

# COMMAND ----------

# Deduplicate on primary key
df_silver = df_silver.dropDuplicates(["sales_order_id"])

# COMMAND ----------

df_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("silver_sales_order_header")

print(f"✅ Sales Order Header processed. Count: {df_silver.count()}")
display(df_silver.limit(10))

# COMMAND ----------
