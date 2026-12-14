# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 · Setup and connectivity check
# MAGIC Run once. Creates the schemas and the landing volume, then tests whether this
# MAGIC Free Edition workspace can reach (a) the public API and (b) your SQL Server.
# MAGIC Free Edition only allows outbound traffic to a limited set of domains, so check this before building anything else.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

for schema in (BRONZE_SCHEMA, SILVER_SCHEMA, GOLD_SCHEMA):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{BRONZE_SCHEMA}.{LANDING_VOLUME}")
display(spark.sql(f"SHOW SCHEMAS IN {CATALOG}"))

# COMMAND ----------

# MAGIC %md ### Test 1 · Can we reach the public API?

# COMMAND ----------

import requests

try:
    r = requests.get(API_BASE_URL, params=api_params(CITIES[0]), timeout=20)
    r.raise_for_status()
    print(f"API OK (HTTP {r.status_code}). Sample keys: {list(r.json().keys())}")
    print("=> Run 02_bronze_ingest with fetch_from_api = true")
except Exception as e:
    print(f"API NOT reachable from this workspace: {e}")
    print("=> Use local_fetch_api.py on your laptop, upload the files to the volume, "
          "and run 02_bronze_ingest with fetch_from_api = false (README 'Fallback A').")

# COMMAND ----------

# MAGIC %md ### Test 2 · Can we reach SQL Server on port 1433?
# MAGIC Skip this if you plan to use the local push script (README 'Option B').

# COMMAND ----------

import socket

try:
    opts = get_sql_options()
    with socket.create_connection((opts["host"], int(opts["port"])), timeout=10):
        print(f"TCP connection to {opts['host']}:{opts['port']} OK")
        print("=> 04_gold_to_sqlserver can write directly (target_mode = direct)")
except Exception as e:
    print(f"SQL Server NOT reachable: {e}")
    print("=> Use target_mode = delta_only in 04 and push with local_push_gold.py (README 'Option B').")