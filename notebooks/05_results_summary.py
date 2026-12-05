# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Results summary
# MAGIC Headline numbers used in the report and the presentation, printed as plain text so they can be
# MAGIC copied straight into documents. Read-only: queries gold/silver, writes nothing.

# COMMAND ----------

dbutils.widgets.text("catalog", "heatshield", "Catalog")
C = dbutils.widgets.get("catalog")
import pandas as pd
pd.set_option("display.width", 220)
pd.set_option("display.max_columns", 30)


REPORT = []


def show(title, sql, n=40):
    df = spark.sql(sql).limit(n).toPandas()
    block = f"### {title}\n" + (df.to_string(index=False) if len(df) else "(no rows)")
    REPORT.append(block)
    print("\n" + block)
    return df

# COMMAND ----------

show("Row counts by layer", f"""
SELECT 'landing files (archive)' AS object, COUNT(*) AS n FROM {C}.ops.ingest_log WHERE endpoint='archive' AND status='ok'
UNION ALL SELECT 'landing bytes (MB)', ROUND(SUM(bytes)/1e6, 1) FROM {C}.ops.ingest_log WHERE endpoint='archive' AND status='ok'
UNION ALL SELECT 'bronze.open_meteo_archive_raw', COUNT(*) FROM {C}.bronze.open_meteo_archive_raw
UNION ALL SELECT 'silver.weather_hourly_validated', COUNT(*) FROM {C}.silver.weather_hourly_validated
UNION ALL SELECT 'silver.weather_hourly', COUNT(*) FROM {C}.silver.weather_hourly
UNION ALL SELECT 'silver.weather_hourly_quarantine', COUNT(*) FROM {C}.silver.weather_hourly_quarantine
UNION ALL SELECT 'gold.city_daily_heat', COUNT(*) FROM {C}.gold.city_daily_heat
UNION ALL SELECT 'gold.heatwave_events', COUNT(*) FROM {C}.gold.heatwave_events
UNION ALL SELECT 'silver first hour', CAST(unix_timestamp(MIN(observed_at)) AS BIGINT) FROM {C}.silver.weather_hourly
""")
show("Time span", f"SELECT MIN(observed_at) first_hour, MAX(observed_at) last_hour FROM {C}.silver.weather_hourly")

# COMMAND ----------

show("Per-city overview (2015 → latest)", f"""
SELECT c.city_name, c.region, c.population,
       t.tmax_p95_c AS hot_day_threshold_c,
       MAX(s.tmax_c) AS record_tmax_c,
       MAX(s.wet_bulb_max_c) AS record_wet_bulb_c,
       SUM(s.hours_wb_ge_28) AS hours_wb_ge_28,
       SUM(s.hours_wb_ge_31) AS hours_wb_ge_31,
       COUNT(DISTINCT s.heatwave_event_id) AS heatwaves
FROM {C}.gold.city_daily_status s
JOIN {C}.silver.dim_city c USING (city_id)
JOIN {C}.gold.city_heat_thresholds t USING (city_id)
GROUP BY ALL ORDER BY record_wet_bulb_c DESC""")

# COMMAND ----------

show("Top 12 heatwaves by heat load", f"""
SELECT city_name, start_date, end_date, duration_days, peak_date, peak_tmax_c, peak_wet_bulb_c, heat_load_c_days, severity
FROM {C}.gold.heatwave_events ORDER BY heat_load_c_days DESC LIMIT 12""")

show("Karachi, June 2015 (daily)", f"""
SELECT obs_date, tmax_c, rh_mean_pct, wet_bulb_max_c, heat_index_max_c, hours_wb_ge_28, is_hot_day, in_heatwave, heat_stress_level
FROM {C}.gold.city_daily_status WHERE city_id='karachi' AND obs_date BETWEEN '2015-06-15' AND '2015-06-27' ORDER BY obs_date""")

show("Heatwave events overlapping documented episodes", f"""
SELECT city_name, start_date, end_date, duration_days, peak_tmax_c, peak_wet_bulb_c, heat_load_c_days, severity
FROM {C}.gold.heatwave_events
WHERE (start_date <= '2015-06-25' AND end_date >= '2015-06-18')
   OR (start_date <= '2024-05-31' AND end_date >= '2024-05-20')
ORDER BY start_date, city_name""")

# COMMAND ----------

show("Heatwave days and dangerous wet-bulb hours per year (all cities)", f"""
SELECT obs_year, SUM(heatwave_days) heatwave_days, SUM(heatwave_events) events,
       SUM(hours_wb_ge_28) hours_wb_ge_28, SUM(hours_wb_ge_31) hours_wb_ge_31,
       ROUND(SUM(person_hours_wb_ge_28)/1e9, 2) AS billion_person_hours_wb_ge_28,
       ROUND(AVG(mean_tmax_may_jul_c), 2) mean_tmax_may_jul_c
FROM {C}.gold.city_yearly_summary GROUP BY obs_year ORDER BY obs_year""")

show("Trend in May–July mean Tmax per city (°C per decade, complete years 2015–2025)", f"""
SELECT city_name, ROUND(regr_slope(mean_tmax_may_jul_c, obs_year) * 10, 2) AS c_per_decade,
       ROUND(regr_r2(mean_tmax_may_jul_c, obs_year), 2) AS r2
FROM {C}.gold.city_yearly_summary WHERE obs_year BETWEEN 2015 AND 2025
GROUP BY city_name ORDER BY c_per_decade DESC""")

show("Stress-level distribution (city-days)", f"""
SELECT heat_stress_rank, heat_stress_level, COUNT(*) city_days, ROUND(100*COUNT(*)/SUM(COUNT(*)) OVER (), 1) pct
FROM {C}.gold.city_daily_status GROUP BY heat_stress_rank, heat_stress_level ORDER BY heat_stress_rank""")

show("Latest status", f"""
SELECT city_name, latest_date, tmax_c, wet_bulb_max_c, heat_stress_level, in_heatwave, wet_bulb_max_7d_c
FROM {C}.gold.city_latest_status ORDER BY wet_bulb_max_c DESC""")

show("Wet-bulb cross-check (Stull vs source)", f"""
SELECT ROUND(AVG(abs(wet_bulb_stull_c - wet_bulb_c)), 3) mean_abs_diff_c,
       ROUND(percentile(abs(wet_bulb_stull_c - wet_bulb_c), 0.99), 2) p99_abs_diff_c,
       ROUND(MAX(abs(wet_bulb_stull_c - wet_bulb_c)), 2) max_abs_diff_c
FROM {C}.silver.weather_hourly""")

show("Latest data-quality gate", f"""
SELECT check_group, check_name, severity, passed, observed_value
FROM {C}.ops.dq_results WHERE run_id = (SELECT max_by(run_id, checked_at) FROM {C}.ops.dq_results)
ORDER BY check_group, check_name""")

# COMMAND ----------

# MAGIC %md ## Everything above in one block (also returned as the task's exit value)

# COMMAND ----------

full = "\n\n".join(REPORT)
print(full)
dbutils.notebook.exit(full[:60000])
