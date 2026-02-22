# Databricks notebook source
from pyspark.sql.functions import (
    col, trim, when, to_date, round as spark_round, initcap,
    current_timestamp, lit, md5, concat_ws, coalesce
)
from pyspark.sql.types import IntegerType, DoubleType, TimestampType
from delta.tables import DeltaTable

# COMMAND ----------

bronze_path = "/Volumes/workspace/default/medallion/bronze/product/"
target_table = "silver_product"

# COMMAND ----------

df_bronze = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(bronze_path)

# COMMAND ----------

def clean_string_null(column):
    """Convert string literals 'null', 'N/A', 'NA', '-', '' to real NULL, then trim."""
    trimmed = trim(col(column))
    return when(trimmed.isin("null", "N/A", "NA", "-", ""), None).otherwise(trimmed)

# COMMAND ----------

# ── Column selection, type casting, string "null" → real NULL ──

df_incoming = df_bronze.select(
    col("ProductID").cast(IntegerType()).alias("product_id"),
    trim(col("Name")).alias("product_name"),
    trim(col("ProductNumber")).alias("product_number"),
    clean_string_null("Color").alias("color"),
    col("StandardCost").cast(DoubleType()).alias("standard_cost"),
    col("ListPrice").cast(DoubleType()).alias("list_price"),
    clean_string_null("Size").alias("size"),
    col("Weight").cast(DoubleType()).alias("weight"),
    col("DaysToManufacture").cast(IntegerType()).alias("days_to_manufacture"),
    clean_string_null("ProductLine").alias("product_line"),
    clean_string_null("Class").alias("product_class"),
    clean_string_null("Style").alias("style"),
    col("ProductSubcategoryID").cast(IntegerType()).alias("product_subcategory_id"),
    col("ProductModelID").cast(IntegerType()).alias("product_model_id"),
    to_date(col("SellStartDate")).alias("sell_start_date"),
    when(trim(col("SellEndDate")).isin("null", "-", ""), None)
        .otherwise(to_date(col("SellEndDate"))).alias("sell_end_date"),
    when(trim(col("DiscontinuedDate")).isin("null", "-", ""), None)
        .otherwise(to_date(col("DiscontinuedDate"))).alias("discontinued_date")
)

# COMMAND ----------

# ── Data quality filters ──

df_incoming = df_incoming.filter(
    (col("product_id").isNotNull()) &
    (col("product_name").isNotNull()) & (trim(col("product_name")) != "")
)

df_incoming = df_incoming.filter(
    (col("standard_cost") >= 0) &
    (col("list_price") >= 0)
)

# COMMAND ----------

# ── Standardize and derive ──

df_incoming = df_incoming.withColumn(
    "color",
    when(col("color").isNotNull(), initcap(col("color"))).otherwise(None)
)

df_incoming = df_incoming.withColumn(
    "profit_margin",
    when(col("list_price") > 0,
         spark_round((col("list_price") - col("standard_cost")) / col("list_price"), 4)
    ).otherwise(None)
)

df_incoming = df_incoming.withColumn(
    "is_active",
    when(col("sell_end_date").isNull() & col("discontinued_date").isNull(), True).otherwise(False)
)

df_incoming = df_incoming.dropDuplicates(["product_id"])

# COMMAND ----------

# ── SCD Type 2: tracked columns and change-detection hash ──
# Tracks attributes that meaningfully change and affect reporting.

tracked_columns = [
    "product_name", "color", "standard_cost", "list_price",
    "product_line", "product_class", "style",
    "product_subcategory_id", "is_active"
]

df_incoming = df_incoming.withColumn(
    "record_hash",
    md5(concat_ws("||", *[coalesce(col(c).cast("string"), lit("__NULL__")) for c in tracked_columns]))
)

# COMMAND ----------

# ── SCD Type 2 MERGE using Delta Lake ──

if spark.catalog.tableExists(target_table):
    target = DeltaTable.forName(spark, target_table)
    df_target_current = target.toDF().filter("is_current = true")

    # Identify changed records
    df_changes = df_incoming.alias("i").join(
        df_target_current.alias("t"),
        col("i.product_id") == col("t.product_id"),
        "inner"
    ).where(
        col("i.record_hash") != col("t.record_hash")
    ).select(col("i.product_id"))

    # Staged updates: NULL merge_key → forces NOT MATCHED branch (inserts new version)
    staged_updates = df_incoming.alias("i").join(
        df_changes.alias("c"),
        col("i.product_id") == col("c.product_id"),
        "inner"
    ).select(
        lit(None).cast(IntegerType()).alias("merge_key"),
        col("i.*")
    )

    # All incoming with real merge_key
    all_incoming = df_incoming.select(
        col("product_id").alias("merge_key"),
        col("*")
    )

    staged_df = all_incoming.unionByName(staged_updates)

    target.alias("t").merge(
        staged_df.alias("s"),
        "t.product_id = s.merge_key AND t.is_current = true"
    ).whenMatchedUpdate(
        condition="t.record_hash != s.record_hash",
        set={
            "effective_start_date": col("t.effective_start_date"),
            "effective_end_date":   current_timestamp(),
            "is_current":           lit(False)
        }
    ).whenNotMatchedInsert(
        values={
            "product_id":             col("s.product_id"),
            "product_name":           col("s.product_name"),
            "product_number":         col("s.product_number"),
            "color":                  col("s.color"),
            "standard_cost":          col("s.standard_cost"),
            "list_price":             col("s.list_price"),
            "size":                   col("s.size"),
            "weight":                 col("s.weight"),
            "days_to_manufacture":    col("s.days_to_manufacture"),
            "product_line":           col("s.product_line"),
            "product_class":          col("s.product_class"),
            "style":                  col("s.style"),
            "product_subcategory_id": col("s.product_subcategory_id"),
            "product_model_id":       col("s.product_model_id"),
            "sell_start_date":        col("s.sell_start_date"),
            "sell_end_date":          col("s.sell_end_date"),
            "discontinued_date":      col("s.discontinued_date"),
            "profit_margin":          col("s.profit_margin"),
            "is_active":              col("s.is_active"),
            "record_hash":            col("s.record_hash"),
            "effective_start_date":   current_timestamp(),
            "effective_end_date":     lit(None).cast(TimestampType()),
            "is_current":             lit(True)
        }
    ).execute()

    print(f"✅ Product SCD2 MERGE completed (incremental).")

else:
    # ── Initial load ──
    df_initial = df_incoming \
        .withColumn("effective_start_date", current_timestamp()) \
        .withColumn("effective_end_date", lit(None).cast(TimestampType())) \
        .withColumn("is_current", lit(True))

    df_initial.write \
        .format("delta") \
        .mode("overwrite") \
        .saveAsTable(target_table)

    print(f"✅ Product SCD2 initial load completed.")

# COMMAND ----------

df_result = spark.table(target_table)
print(f"Total records: {df_result.count()}")
print(f"Current records: {df_result.filter('is_current = true').count()}")
print(f"Historical records: {df_result.filter('is_current = false').count()}")
display(df_result.orderBy("product_id", "effective_start_date").limit(20))

# COMMAND ----------
