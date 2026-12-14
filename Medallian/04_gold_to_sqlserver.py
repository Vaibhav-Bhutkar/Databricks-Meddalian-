# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04 · Gold: business tables → SQL Server
# MAGIC Builds two gold tables from silver:
# MAGIC - `agg_weather_daily`: one row per city per day (min / max / avg temp, rain, humidity, wind)
# MAGIC - `fact_weather_hourly`: the clean hourly readings, ready for reporting
# MAGIC
# MAGIC A Delta copy is always saved in `workspace.gold` (handy for checks and needed by Option B).
# MAGIC With `target_mode = direct`, the tables are also written straight to SQL Server.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

dbutils.widgets.dropdown("target_mode", "direct", ["direct", "delta_only"],
                         "direct = write to SQL Server; delta_only = use local_push_gold.py")
TARGET_MODE = dbutils.widgets.get("target_mode")

# COMMAND ----------

from pyspark.sql import functions as F

silver = spark.table(SILVER_TABLE)

daily = (
    silver.groupBy("city", "observation_date")
    .agg(
        F.round(F.min("temperature_c"), 2).alias("min_temp_c"),
        F.round(F.max("temperature_c"), 2).alias("max_temp_c"),
        F.round(F.avg("temperature_c"), 2).alias("avg_temp_c"),
        F.round(F.sum("precipitation_mm"), 2).alias("total_precip_mm"),
        F.round(F.avg("humidity_pct"), 2).alias("avg_humidity_pct"),
        F.round(F.max("wind_speed_kmh"), 2).alias("max_wind_kmh"),
        F.count("*").cast("int").alias("hours_recorded"),
    )
    .withColumn("gold_loaded_at", F.current_timestamp())
)

hourly = silver.select(
    "city", "observation_ts", "observation_date",
    F.col("observation_hour").cast("int").alias("observation_hour"),
    "temperature_c", "humidity_pct", "precipitation_mm", "wind_speed_kmh",
    "latitude", "longitude",
).withColumn("gold_loaded_at", F.current_timestamp())

# Delta hand-off copy
daily.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD_DAILY_TABLE)
hourly.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD_HOURLY_TABLE)
display(spark.table(GOLD_DAILY_TABLE).orderBy("city", "observation_date"))

# COMMAND ----------

# MAGIC %md ### Write to SQL Server (bundled `sqlserver` connector, works on serverless)

# COMMAND ----------

def write_sqlserver(df, table, opts):
    (
        df.write.format("sqlserver")
        .mode("overwrite")
        .option("truncate", "true")      # keep the SQL table + its keys, just replace rows
        .option("host", opts["host"])
        .option("port", opts["port"])
        .option("database", opts["database"])
        .option("dbtable", table)
        .option("user", opts["user"])
        .option("password", opts["password"])
        .option("encrypt", "true")
        .save()
    )
    print(f"wrote {df.count()} rows -> {opts['database']}.{table}")

if TARGET_MODE == "direct":
    opts = get_sql_options()
    write_sqlserver(spark.table(GOLD_DAILY_TABLE), SQL_TABLE_DAILY, opts)
    write_sqlserver(spark.table(GOLD_HOURLY_TABLE), SQL_TABLE_HOURLY, opts)
else:
    print("delta_only: gold is in", GOLD_DAILY_TABLE, "and", GOLD_HOURLY_TABLE,
          "- now run local_push_gold.py on your laptop.")