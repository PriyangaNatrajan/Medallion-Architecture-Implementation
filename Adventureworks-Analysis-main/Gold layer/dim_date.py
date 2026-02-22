# Databricks notebook source
from pyspark.sql.functions import (
    col, year, quarter, month, dayofmonth, dayofweek,
    weekofyear, date_format, when
)

# COMMAND ----------

df_date_spine = spark.sql("""
    SELECT EXPLODE(SEQUENCE(
        TO_DATE('2005-01-01'),
        TO_DATE('2015-12-31'),
        INTERVAL 1 DAY
    )) AS date_day
""")

# COMMAND ----------

df_dim_date = df_date_spine.select(
    date_format(col("date_day"), "yyyyMMdd").cast("int").alias("date_key"),
    col("date_day").alias("full_date"),
    year(col("date_day")).alias("year"),
    quarter(col("date_day")).alias("quarter"),
    date_format(col("date_day"), "yyyy-QQ").alias("year_quarter"),
    month(col("date_day")).alias("month"),
    date_format(col("date_day"), "MMMM").alias("month_name"),
    date_format(col("date_day"), "MMM").alias("month_short"),
    dayofmonth(col("date_day")).alias("day"),
    dayofweek(col("date_day")).alias("day_of_week"),
    date_format(col("date_day"), "EEEE").alias("day_name"),
    weekofyear(col("date_day")).alias("week_of_year"),
    when(dayofweek(col("date_day")).isin(1, 7), True).otherwise(False).alias("is_weekend")
)

# COMMAND ----------

df_dim_date.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("gold_dim_date")

print(f"✅ dim_date processed. Count: {df_dim_date.count()}")
display(df_dim_date.limit(10))

# COMMAND ----------
