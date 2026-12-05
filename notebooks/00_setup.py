# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup
# MAGIC Creates the Unity Catalog objects HeatShield needs and checks the environment.
# MAGIC Safe to re-run: every statement is idempotent.

# COMMAND ----------

dbutils.widgets.text("catalog", "heatshield", "Catalog")
CATALOG = dbutils.widgets.get("catalog")

# COMMAND ----------

# MAGIC %md ## 1 · Environment checks

# COMMAND ----------

import sys, requests

print("python", sys.version.split()[0])
try:
    import databricks.sdk as _sdk
    print("databricks-sdk", _sdk.version.__version__)
except Exception as e:  # noqa: BLE001
    print("databricks-sdk not importable:", e)

PROBES = {
    "open-meteo archive": "https://archive-api.open-meteo.com/v1/archive?latitude=24.86&longitude=67.01&start_date=2024-05-01&end_date=2024-05-01&hourly=temperature_2m",
    "open-meteo geocoding": "https://geocoding-api.open-meteo.com/v1/search?name=Karachi&count=1",
    "github raw": "https://raw.githubusercontent.com/AbdurRafey237/heatshield-pakistan/main/notebooks/00_setup.py",
    "pypi": "https://pypi.org/simple/requests/",
}
egress = {}
for name, url in PROBES.items():
    try:
        r = requests.get(url, timeout=20)
        egress[name] = f"HTTP {r.status_code}"
    except Exception as e:  # noqa: BLE001
        egress[name] = f"BLOCKED ({type(e).__name__})"
    print(f"{name:22s} -> {egress[name]}")

# COMMAND ----------

# MAGIC %md ## 2 · Unity Catalog objects

# COMMAND ----------

try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG} COMMENT 'HeatShield Pakistan lakehouse'")
    print(f"catalog {CATALOG}: ok")
except Exception as e:  # noqa: BLE001
    print(f"catalog {CATALOG}: FAILED -> {str(e)[:300]}")

SCHEMAS = {
    "landing": "Raw files exactly as received from the source APIs (Unity Catalog volume).",
    "bronze": "Raw records loaded by Auto Loader, one row per landed file.",
    "silver": "Cleaned, typed, de-duplicated hourly observations and dimensions.",
    "gold": "Business-level heat-stress metrics, heatwave events and trends.",
    "ops": "Ingestion log and data-quality results.",
}
for schema, comment in SCHEMAS.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema} COMMENT '{comment}'")
    print(f"schema {CATALOG}.{schema}: ok")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.landing.raw COMMENT 'Immutable landing zone for API responses'")
print(f"volume {CATALOG}.landing.raw: ok")
dbutils.fs.mkdirs(f"/Volumes/{CATALOG}/landing/raw/open_meteo/archive")
dbutils.fs.mkdirs(f"/Volumes/{CATALOG}/landing/raw/open_meteo/geocoding")
print("landing folders: ok")

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {CATALOG}"))
