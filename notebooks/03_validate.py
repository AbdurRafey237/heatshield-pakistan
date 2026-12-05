# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Validate — prove the outputs are correct
# MAGIC
# MAGIC Runs after every pipeline refresh (last task of the job). Each check is a SQL query with an
# MAGIC expected result. Results are appended to `<catalog>.ops.dq_results`; if any **error**-level check
# MAGIC fails the notebook raises, which fails the job run and stops bad data from being trusted.
# MAGIC
# MAGIC | Group | What it proves |
# MAGIC |---|---|
# MAGIC | Completeness | every landed file reached bronze; every city has an unbroken hourly series |
# MAGIC | Uniqueness | exactly one row per city-hour (silver) and per city-day (gold) |
# MAGIC | Validity | no nulls in key columns; physics holds (wet-bulb ≤ dry-bulb) |
# MAGIC | Accuracy | an independent wet-bulb formula agrees with the source; gold re-computes from silver exactly |
# MAGIC | Business logic | documented real heatwaves are detected as events |

# COMMAND ----------

dbutils.widgets.text("catalog", "heatshield", "Catalog")
CATALOG = dbutils.widgets.get("catalog")

import datetime as dt
import json
import uuid

RUN_ID = uuid.uuid4().hex[:12]
NOW = dt.datetime.now(dt.timezone.utc)
C = CATALOG
results = []


def check(name, group, severity, sql, passes, description):
    """Run one SQL check. `passes` is a function of the single value the query returns."""
    try:
        value = spark.sql(sql).collect()[0][0]
        ok = bool(passes(value))
    except Exception as e:  # a check that cannot run counts as a failure
        value, ok = f"ERROR: {str(e)[:200]}", False
    results.append(dict(run_id=RUN_ID, checked_at=NOW, check_name=name, check_group=group,
                        severity=severity, description=description, observed_value=str(value), passed=ok))
    print(f"{'PASS' if ok else 'FAIL'}  [{severity:5s}] {name:38s} -> {value}")

# COMMAND ----------

# MAGIC %md ## Completeness

# COMMAND ----------

check("landed_files_reached_bronze", "completeness", "error", f"""
  SELECT COUNT(*) FROM (
    SELECT file_path FROM {C}.ops.ingest_log WHERE endpoint IN ('archive', 'demo') AND status = 'ok'
    EXCEPT
    SELECT regexp_replace(source_file, '^dbfs:', '') FROM {C}.bronze.open_meteo_archive_raw)
""", lambda v: v == 0, "Every file the ingest notebook landed appears in bronze (0 missing).")

check("all_cities_present", "completeness", "error", f"""
  SELECT (SELECT COUNT(*) FROM {C}.silver.dim_city) - COUNT(DISTINCT city_id) FROM {C}.gold.city_daily_heat
""", lambda v: v == 0, "Every city in dim_city has daily gold rows.")

check("hourly_series_unbroken", "completeness", "warn", f"""
  SELECT COUNT(*) FROM (
    SELECT city_id,
           COUNT(*) AS n,
           (unix_timestamp(MAX(observed_at)) - unix_timestamp(MIN(observed_at))) / 3600 + 1 AS expected
    FROM {C}.silver.weather_hourly GROUP BY city_id) WHERE n <> expected
""", lambda v: v == 0, "Cities whose hourly series has gaps (warn: expected while a backfill is still resuming).")

# COMMAND ----------

# MAGIC %md ## Uniqueness & validity

# COMMAND ----------

check("silver_unique_city_hour", "uniqueness", "error", f"""
  SELECT COUNT(*) - COUNT(DISTINCT city_id, observed_at) FROM {C}.silver.weather_hourly
""", lambda v: v == 0, "No duplicate (city, hour) keys after AUTO CDC.")

check("gold_unique_city_day", "uniqueness", "error", f"""
  SELECT COUNT(*) - COUNT(DISTINCT city_id, obs_date) FROM {C}.gold.city_daily_heat
""", lambda v: v == 0, "No duplicate (city, day) rows in gold.")

check("silver_no_null_keys_or_measures", "validity", "error", f"""
  SELECT COUNT_IF(city_id IS NULL OR observed_at IS NULL OR temperature_c IS NULL
                  OR relative_humidity_pct IS NULL OR wet_bulb_c IS NULL)
  FROM {C}.silver.weather_hourly
""", lambda v: v == 0, "Key and measure columns are never null in silver.")

check("silver_wet_bulb_le_dry_bulb", "validity", "error", f"""
  SELECT COUNT_IF(wet_bulb_c > temperature_c + 0.5) FROM {C}.silver.weather_hourly
""", lambda v: v == 0, "Physics: wet-bulb temperature never exceeds air temperature.")

check("quarantine_rate_below_1pct", "validity", "warn", f"""
  SELECT ROUND(100 * (SELECT COUNT(*) FROM {C}.silver.weather_hourly_quarantine)
               / GREATEST((SELECT COUNT(*) FROM {C}.silver.weather_hourly_validated), 1), 4)
""", lambda v: v < 1, "Share of exploded rows that were quarantined (%).")

# COMMAND ----------

# MAGIC %md ## Accuracy

# COMMAND ----------

check("stull_wet_bulb_cross_check", "accuracy", "error", f"""
  SELECT ROUND(AVG(abs(wet_bulb_stull_c - wet_bulb_c)), 3) FROM {C}.silver.weather_hourly
""", lambda v: v is not None and v < 0.3,
     "Mean |Stull(T, RH) - source wet-bulb| < 0.3 °C: proves the hourly arrays were zipped in the right order.")

check("gold_hours_reconcile_with_silver", "accuracy", "error", f"""
  SELECT (SELECT SUM(hours_observed) FROM {C}.gold.city_daily_heat)
       - (SELECT COUNT(*) FROM {C}.silver.weather_hourly)
""", lambda v: v == 0, "Sum of hours in gold daily rows equals silver row count.")

check("gold_daily_max_recomputes_exactly", "accuracy", "error", f"""
  SELECT COUNT(*) FROM {C}.gold.city_daily_heat g
  JOIN (SELECT city_id, obs_date, ROUND(MAX(temperature_c), 1) AS tmax_c, ROUND(MAX(wet_bulb_c), 1) AS wb
        FROM {C}.silver.weather_hourly GROUP BY city_id, obs_date) s USING (city_id, obs_date)
  WHERE g.tmax_c <> s.tmax_c OR g.wet_bulb_max_c <> s.wb
""", lambda v: v == 0, "Re-computing daily Tmax and max wet-bulb from silver gives identical gold values.")

# COMMAND ----------

# MAGIC %md ## Business logic: does the system recognise real, documented heatwaves?

# COMMAND ----------

KNOWN_EVENTS = [
    # (city, window start, window end, severity, note)
    ("karachi", "2015-06-18", "2015-06-24", "error", "Karachi heatwave of June 2015"),
    ("jacobabad", "2024-05-20", "2024-05-31", "warn", "Sindh heatwave of late May 2024"),
]
for city, start, end, sev, note in KNOWN_EVENTS:
    check(f"detects_{city}_{start[:7].replace('-', '_')}", "business_logic", sev, f"""
      SELECT COUNT(*) FROM {C}.gold.heatwave_events
      WHERE city_id = '{city}' AND start_date <= DATE'{end}' AND end_date >= DATE'{start}'
    """, lambda v: v >= 1, f"{note} is detected as at least one heatwave event.")

check("data_is_fresh", "freshness", "warn", f"""
  SELECT date_diff(current_date(), MAX(obs_date)) FROM {C}.gold.city_daily_heat
""", lambda v: v is not None and v <= 10, "Days since the newest observation (ERA5 is published ~5 days late).")

# COMMAND ----------

# MAGIC %md ## Record results and fail loudly if needed

# COMMAND ----------

from pyspark.sql import types as T

schema = T.StructType([
    T.StructField("run_id", T.StringType()), T.StructField("checked_at", T.TimestampType()),
    T.StructField("check_name", T.StringType()), T.StructField("check_group", T.StringType()),
    T.StructField("severity", T.StringType()), T.StructField("description", T.StringType()),
    T.StructField("observed_value", T.StringType()), T.StructField("passed", T.BooleanType()),
])
df = spark.createDataFrame([tuple(r[f.name] for f in schema) for r in results], schema)
df.write.mode("append").option("mergeSchema", "true").saveAsTable(f"{C}.ops.dq_results")
display(df.select("check_group", "check_name", "severity", "passed", "observed_value", "description"))

failed_errors = [r["check_name"] for r in results if not r["passed"] and r["severity"] == "error"]
failed_warns = [r["check_name"] for r in results if not r["passed"] and r["severity"] == "warn"]
summary = {"run_id": RUN_ID, "checks": len(results), "passed": sum(r["passed"] for r in results),
           "failed_errors": failed_errors, "failed_warnings": failed_warns}
print(json.dumps(summary))
if failed_errors:
    raise AssertionError(f"Data-quality gate failed: {failed_errors}")
dbutils.notebook.exit(json.dumps(summary))
