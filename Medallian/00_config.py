# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 00 · Config
# MAGIC Shared settings for every layer. The other notebooks load this with `%run ./00_config`.
# MAGIC Change cities, table names or the secret scope here, in one place.

# COMMAND ----------

# ---------- Unity Catalog locations ----------
CATALOG = "meddalian"         # Free Edition ships with the `workspace` catalog
BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"           # Delta hand-off copy of gold (the real gold store is SQL Server)
LANDING_VOLUME = "raw_landing"

VOLUME_ROOT = f"/Volumes/{CATALOG}/{BRONZE_SCHEMA}/{LANDING_VOLUME}"
LANDING_PATH = f"{VOLUME_ROOT}/open_meteo"                       # raw JSON files land here
SCHEMA_PATH = f"{VOLUME_ROOT}/_autoloader/schemas/weather_raw"   # Auto Loader schema tracking
CHECKPOINT_PATH = f"{VOLUME_ROOT}/_autoloader/checkpoints/weather_raw"

BRONZE_TABLE = f"{CATALOG}.{BRONZE_SCHEMA}.weather_raw"
SILVER_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.weather_hourly"
SILVER_REJECTS_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.weather_hourly_rejects"
GOLD_DAILY_TABLE = f"{CATALOG}.{GOLD_SCHEMA}.weather_daily"
GOLD_HOURLY_TABLE = f"{CATALOG}.{GOLD_SCHEMA}.weather_hourly"

# ---------- Source: Open-Meteo public API (free, no API key) ----------
API_BASE_URL = "https://api.open-meteo.com/v1/forecast"
HOURLY_VARS = ["temperature_2m", "relative_humidity_2m", "precipitation", "wind_speed_10m"]
PAST_DAYS = 7          # how many days of history each call returns
CITIES = [
    {"city": "Mumbai",    "lat": 19.0760, "lon": 72.8777},
    {"city": "Delhi",     "lat": 28.6139, "lon": 77.2090},
    {"city": "Bengaluru", "lat": 12.9716, "lon": 77.5946},
    {"city": "Chennai",   "lat": 13.0827, "lon": 80.2707},
    {"city": "Kolkata",   "lat": 22.5726, "lon": 88.3639},
    {"city": "Hyderabad", "lat": 17.3850, "lon": 78.4867},
]

def api_params(c):
    return {
        "latitude": c["lat"],
        "longitude": c["lon"],
        "hourly": ",".join(HOURLY_VARS),
        "past_days": PAST_DAYS,
        "forecast_days": 1,
        "timezone": "UTC",
    }

# ---------- Target: SQL Server (gold) ----------
SECRET_SCOPE = "medallion"
SQL_TABLE_DAILY = "dbo.agg_weather_daily"
SQL_TABLE_HOURLY = "dbo.fact_weather_hourly"

def get_sql_options():
    """Reads SQL Server connection details from a Databricks secret scope (see README step 4)."""
    try:
        return {
            "host": dbutils.secrets.get(SECRET_SCOPE, "sql_host"),
            "port": dbutils.secrets.get(SECRET_SCOPE, "sql_port"),
            "database": dbutils.secrets.get(SECRET_SCOPE, "sql_database"),
            "user": dbutils.secrets.get(SECRET_SCOPE, "sql_user"),
            "password": dbutils.secrets.get(SECRET_SCOPE, "sql_password"),
        }
    except Exception as e:
        raise RuntimeError(
            f"Could not read secrets from scope '{SECRET_SCOPE}'. "
            "Create the scope and keys first (README step 4)."
        ) from e

print("Config loaded:", BRONZE_TABLE, "->", SILVER_TABLE, "->", SQL_TABLE_DAILY)