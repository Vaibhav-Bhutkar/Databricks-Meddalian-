# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03 · Silver: clean, validate, deduplicate
# MAGIC - Flatten the nested API response into one row per city per hour
# MAGIC - Cast types, standardise names and units
# MAGIC - Apply data-quality rules; bad rows go to a rejects table with a reason
# MAGIC - Deduplicate (the API returns overlapping days on every run)
# MAGIC - `MERGE` into silver so reruns never create duplicates

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

bronze = spark.table(BRONZE_TABLE)

# 1) Pull the parallel hourly arrays up to top-level columns
flat = bronze.select(
    "city", "batch_id",
    F.col("ingested_at").cast("timestamp").alias("ingested_at"),
    F.col("payload.latitude").alias("latitude"),
    F.col("payload.longitude").alias("longitude"),
    F.col("payload.elevation").alias("elevation_m"),
    F.col("payload.hourly.time").alias("time"),
    F.col("payload.hourly.temperature_2m").alias("temperature_2m"),
    F.col("payload.hourly.relative_humidity_2m").alias("relative_humidity_2m"),
    F.col("payload.hourly.precipitation").alias("precipitation"),
    F.col("payload.hourly.wind_speed_10m").alias("wind_speed_10m"),
)

# 2) Zip the arrays together and explode: one row per hour
exploded = flat.select(
    "city", "batch_id", "ingested_at", "latitude", "longitude", "elevation_m",
    F.explode(F.arrays_zip("time", "temperature_2m", "relative_humidity_2m",
                           "precipitation", "wind_speed_10m")).alias("h"),
)

# 3) Types, names, units
typed = exploded.select(
    F.initcap(F.trim("city")).alias("city"),
    F.to_timestamp("h.time", "yyyy-MM-dd'T'HH:mm").alias("observation_ts"),
    F.col("h.temperature_2m").cast("double").alias("temperature_c"),
    F.col("h.relative_humidity_2m").cast("double").alias("humidity_pct"),
    F.col("h.precipitation").cast("double").alias("precipitation_mm"),
    F.col("h.wind_speed_10m").cast("double").alias("wind_speed_kmh"),
    F.col("latitude").cast("double").alias("latitude"),
    F.col("longitude").cast("double").alias("longitude"),
    F.col("elevation_m").cast("double").alias("elevation_m"),
    "batch_id", "ingested_at",
)

# COMMAND ----------

# MAGIC %md ### Data-quality rules

# COMMAND ----------

rules = {
    "missing_timestamp":    F.col("observation_ts").isNull(),
    "missing_temperature":  F.col("temperature_c").isNull(),
    "temperature_out_of_range": ~F.col("temperature_c").between(-90, 60),
    "humidity_out_of_range":    ~F.col("humidity_pct").between(0, 100),
    "negative_precipitation":   F.col("precipitation_mm") < 0,
    "negative_wind":            F.col("wind_speed_kmh") < 0,
}
# A rule "fails" only when it evaluates to true (nulls in optional fields don't fail it)
reason = F.concat_ws(",", *[F.when(F.coalesce(cond, F.lit(False)), F.lit(name)) for name, cond in rules.items()])
checked = typed.withColumn("dq_reason", reason)

valid = checked.filter(F.col("dq_reason") == "").drop("dq_reason")
rejects = checked.filter(F.col("dq_reason") != "")

# COMMAND ----------

# MAGIC %md ### Deduplicate: keep the most recently ingested reading per city + hour

# COMMAND ----------

w = Window.partitionBy("city", "observation_ts").orderBy(F.col("ingested_at").desc())
silver_src = (
    valid.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    .withColumn("observation_date", F.to_date("observation_ts"))
    .withColumn("observation_hour", F.hour("observation_ts"))
    .withColumn("_silver_updated_at", F.current_timestamp())
)

# COMMAND ----------

# MAGIC %md ### MERGE into silver (idempotent upsert)

# COMMAND ----------

if not spark.catalog.tableExists(SILVER_TABLE):
    silver_src.limit(0).write.format("delta").saveAsTable(SILVER_TABLE)

(
    DeltaTable.forName(spark, SILVER_TABLE).alias("t")
    .merge(silver_src.alias("s"), "t.city = s.city AND t.observation_ts = s.observation_ts")
    .whenMatchedUpdateAll(condition="s.ingested_at > t.ingested_at")   # newer data wins
    .whenNotMatchedInsertAll()
    .execute()
)

rejects.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(SILVER_REJECTS_TABLE)

# COMMAND ----------

print("Silver rows:  ", spark.table(SILVER_TABLE).count())
print("Rejected rows:", spark.table(SILVER_REJECTS_TABLE).count())
display(spark.sql(f"SELECT * FROM {SILVER_TABLE} ORDER BY city, observation_ts DESC LIMIT 50"))