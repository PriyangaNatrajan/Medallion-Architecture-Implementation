# Databricks notebook source
from pyspark.sql.functions import (
    col, trim, when, regexp_extract, current_timestamp, lit,
    md5, concat_ws, coalesce
)
from pyspark.sql.types import IntegerType, TimestampType
from delta.tables import DeltaTable

# COMMAND ----------

bronze_path = "/Volumes/workspace/default/medallion/bronze/customer/"
target_table = "silver_customer"

# COMMAND ----------

df_bronze = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(bronze_path)

# COMMAND ----------

# ── Column selection, type casting, string "null" → real NULL ──

df_incoming = df_bronze.select(
    col("CustomerID").cast(IntegerType()).alias("customer_id"),
    col("PersonID").cast(IntegerType()).alias("person_id"),
    col("StoreID").cast(IntegerType()).alias("store_id"),
    col("TerritoryID").cast(IntegerType()).alias("territory_id"),
    trim(col("AccountNumber")).alias("account_number")
)

# COMMAND ----------

df_incoming = df_incoming.withColumn(
    "customer_type",
    when(col("store_id").isNotNull(), "Store").otherwise("Individual")
)

# COMMAND ----------

# ── Data quality filters ──

df_incoming = df_incoming.filter(col("customer_id").isNotNull())

df_incoming = df_incoming.filter(
    regexp_extract(col("account_number"), r"^AW\d+$", 0) != ""
)

df_incoming = df_incoming.dropDuplicates(["customer_id"])

# COMMAND ----------

# ── SCD Type 2: tracked columns and change-detection hash ──

tracked_columns = ["person_id", "store_id", "territory_id", "account_number", "customer_type"]

df_incoming = df_incoming.withColumn(
    "record_hash",
    md5(concat_ws("||", *[coalesce(col(c).cast("string"), lit("__NULL__")) for c in tracked_columns]))
)

# COMMAND ----------

# ── SCD Type 2 MERGE using Delta Lake ──

if spark.catalog.tableExists(target_table):
    target = DeltaTable.forName(spark, target_table)
    df_target_current = target.toDF().filter("is_current = true")

    # Identify changed records: exist in target but hash differs
    df_changes = df_incoming.alias("i").join(
        df_target_current.alias("t"),
        col("i.customer_id") == col("t.customer_id"),
        "inner"
    ).where(
        col("i.record_hash") != col("t.record_hash")
    ).select(col("i.customer_id"))

    # Staged updates: changed records with NULL merge_key → forces NOT MATCHED (inserts new version)
    staged_updates = df_incoming.alias("i").join(
        df_changes.alias("c"),
        col("i.customer_id") == col("c.customer_id"),
        "inner"
    ).select(
        lit(None).cast(IntegerType()).alias("merge_key"),
        col("i.*")
    )

    # All incoming rows with real merge_key → matches existing (triggers expire if changed)
    all_incoming = df_incoming.select(
        col("customer_id").alias("merge_key"),
        col("*")
    )

    # Union: real merge_key rows + NULL merge_key rows (new versions of changed records)
    staged_df = all_incoming.unionByName(staged_updates)

    # Single MERGE:
    #   MATCHED + hash differs → expire old record
    #   NOT MATCHED → insert (brand new records + new versions of changed records)
    target.alias("t").merge(
        staged_df.alias("s"),
        "t.customer_id = s.merge_key AND t.is_current = true"
    ).whenMatchedUpdate(
        condition="t.record_hash != s.record_hash",
        set={
            "effective_end_date": current_timestamp(),
            "is_current": lit(False)
        }
    ).whenNotMatchedInsert(
        values={
            "customer_id":          col("s.customer_id"),
            "person_id":            col("s.person_id"),
            "store_id":             col("s.store_id"),
            "territory_id":         col("s.territory_id"),
            "account_number":       col("s.account_number"),
            "customer_type":        col("s.customer_type"),
            "record_hash":          col("s.record_hash"),
            "effective_start_date": current_timestamp(),
            "effective_end_date":   lit(None).cast(TimestampType()),
            "is_current":           lit(True)
        }
    ).execute()

    print(f"✅ Customer SCD2 MERGE completed (incremental).")

else:
    # ── Initial load: write all records with SCD columns ──
    df_initial = df_incoming \
        .withColumn("effective_start_date", current_timestamp()) \
        .withColumn("effective_end_date", lit(None).cast(TimestampType())) \
        .withColumn("is_current", lit(True))

    df_initial.write \
        .format("delta") \
        .mode("overwrite") \
        .saveAsTable(target_table)

    print(f"✅ Customer SCD2 initial load completed.")

# COMMAND ----------

df_result = spark.table(target_table)
print(f"Total records: {df_result.count()}")
print(f"Current records: {df_result.filter('is_current = true').count()}")
print(f"Historical records: {df_result.filter('is_current = false').count()}")
display(df_result.orderBy("customer_id", "effective_start_date").limit(20))

# COMMAND ----------
