# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02 · Bronze: ingest raw API data
# MAGIC 1. **Land**: call the API and save each response, untouched, as a JSON file in a UC volume.
# MAGIC 2. **Load**: Auto Loader picks up only the *new* files and appends them to the bronze Delta table.
# MAGIC
# MAGIC Bronze rule: keep the data exactly as the source sent it, plus metadata (when, which file, which batch).

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

dbutils.widgets.dropdown("fetch_from_api", "true", ["true", "false"],
                         "Call the API (false = only load files already in the volume)")
FETCH_FROM_API = dbutils.widgets.get("fetch_from_api") == "true"

# COMMAND ----------

# MAGIC %md ### Step 1 · Land raw JSON files

# COMMAND ----------

import json, os, time, uuid, requests
from datetime import datetime, timezone

def fetch_with_retry(params, attempts=3):
    for i in range(1, attempts + 1):
        try:
            r = requests.get(API_BASE_URL, params=params, timeout=30)
            r.raise_for_status()
            return r.json()
        except Exception as e:
            if i == attempts:
                raise
            print(f"  attempt {i} failed ({e}); retrying...")
            time.sleep(2 * i)

if FETCH_FROM_API:
    batch_id = str(uuid.uuid4())
    now = datetime.now(timezone.utc)
    target_dir = f"{LANDING_PATH}/ingest_date={now:%Y-%m-%d}"
    os.makedirs(target_dir, exist_ok=True)

    for c in CITIES:
        params = api_params(c)
        record = {
            "source": "open-meteo",
            "city": c["city"],
            "batch_id": batch_id,
            "ingested_at": now.isoformat(),
            "request_params": {k: str(v) for k, v in params.items()},
            "payload": fetch_with_retry(params),   # raw response, untouched
        }
        path = f"{target_dir}/{c['city'].lower()}_{now:%H%M%S}.json"
        with open(path, "w") as f:
            f.write(json.dumps(record))          # one JSON object per line
        print("landed", path)
else:
    print("Skipping API call; loading whatever is already in", LANDING_PATH)

# COMMAND ----------

# MAGIC %md ### Step 2 · Auto Loader → bronze Delta table (incremental, exactly-once)

# COMMAND ----------

from pyspark.sql import functions as F

query = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", SCHEMA_PATH)
    .option("cloudFiles.inferColumnTypes", "true")
    .load(LANDING_PATH)
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_bronze_loaded_at", F.current_timestamp())
    .writeStream
    .option("checkpointLocation", CHECKPOINT_PATH)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)        # process all new files, then stop (batch-style)
    .toTable(BRONZE_TABLE)
)
query.awaitTermination()

# COMMAND ----------

display(spark.sql(f"""
    SELECT city, batch_id, ingested_at, _source_file, _bronze_loaded_at
    FROM {BRONZE_TABLE} ORDER BY _bronze_loaded_at DESC LIMIT 20
"""))
print("Bronze rows (one per API response):", spark.table(BRONZE_TABLE).count())