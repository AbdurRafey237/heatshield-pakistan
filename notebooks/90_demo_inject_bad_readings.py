# Databricks notebook source
# MAGIC %md
# MAGIC # 90 · Live demo — a faulty "sensor" file arrives
# MAGIC
# MAGIC Lands one extra file in the Open-Meteo format whose six readings are all physically impossible
# MAGIC (99.9 °C, 140 % humidity, wet-bulb hotter than the air…). After the next pipeline update:
# MAGIC
# MAGIC * the six rows appear in `silver.weather_hourly_quarantine`, each tagged with the rule it broke;
# MAGIC * the pipeline's **Data quality** tab shows the dropped records per expectation;
# MAGIC * `silver.weather_hourly` and every gold table are unchanged.
# MAGIC
# MAGIC The file is logged in `ops.ingest_log` with `endpoint = 'demo'` so the completeness check still balances.

# COMMAND ----------

dbutils.widgets.text("catalog", "heatshield", "Catalog")
CATALOG = dbutils.widgets.get("catalog")

import datetime as dt
import hashlib
import json
import os

run_ts = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
hours = [f"2026-11-30T{h:02d}:00" for h in range(6)]
payload = {
    "latitude": 25.0, "longitude": 67.0, "generationtime_ms": 0.1, "utc_offset_seconds": 18000,
    "timezone": "Asia/Karachi", "timezone_abbreviation": "GMT+5", "elevation": 8.0,
    "hourly_units": {"time": "iso8601", "temperature_2m": "°C"},
    "hourly": {
        "time": hours,
        #                          temp rule  humidity  physics   temp rule  humidity  physics
        "temperature_2m":          [99.9,     25.0,     30.0,     -55.0,     24.0,     31.0],
        "relative_humidity_2m":    [40,       140,      60,       50,        -5,       55],
        "dew_point_2m":            [20.0,     20.0,     20.0,     20.0,      20.0,     20.0],
        "apparent_temperature":    [30.0,     30.0,     30.0,     30.0,      30.0,     30.0],
        "wet_bulb_temperature_2m": [25.0,     22.0,     38.0,     20.0,      18.0,     40.0],
        "wind_speed_10m":          [10.0] * 6,
        "shortwave_radiation":     [0.0] * 6,
        "precipitation":           [0.0] * 6,
    },
}
body = json.dumps(payload).encode()
folder = f"/Volumes/{CATALOG}/landing/raw/open_meteo/archive/city=karachi/year=2026"
os.makedirs(folder, exist_ok=True)
path = f"{folder}/DEMO_sensor_glitch_{run_ts}.json"
with open(f"{folder}/_inprogress_DEMO_{run_ts}.json", "wb") as f:
    f.write(body)
os.rename(f"{folder}/_inprogress_DEMO_{run_ts}.json", path)

spark.sql(f"""
  INSERT INTO {CATALOG}.ops.ingest_log
  VALUES ('demo_{run_ts}', 'demo', current_timestamp(), 'karachi', 'demo', DATE'2026-11-30', DATE'2026-11-30',
          200, {len(body)}, '{hashlib.sha256(body).hexdigest()}', '{path}', 'ok', 'live-demo faulty file')
""")
print("landed", path)

# COMMAND ----------

# MAGIC %md ### After running the pipeline, look at what was caught

# COMMAND ----------

display(spark.sql(f"""
  SELECT failed_rule, observed_at, temperature_c, relative_humidity_pct, wet_bulb_c, source_file
  FROM {CATALOG}.silver.weather_hourly_quarantine
  ORDER BY landed_at DESC, observed_at
  LIMIT 20
"""))
