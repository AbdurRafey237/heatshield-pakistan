# Databricks notebook source
# MAGIC %md
# MAGIC # 91 · Live demo — what did the pipeline catch?
# MAGIC Shows the quarantined rows (one per broken rule) and proves silver/gold were not touched.

# COMMAND ----------

dbutils.widgets.text("catalog", "heatshield", "Catalog")
C = dbutils.widgets.get("catalog")

q = spark.sql(f"""
  SELECT failed_rule, observed_at, temperature_c, relative_humidity_pct, wet_bulb_c,
         regexp_extract(source_file, '[^/]+$', 0) AS file
  FROM {C}.silver.weather_hourly_quarantine
  ORDER BY landed_at DESC, observed_at
  LIMIT 12""")
display(q)
print(q.toPandas().to_string(index=False))

leak = spark.sql(f"""
  SELECT COUNT(*) FROM {C}.silver.weather_hourly
  WHERE temperature_c > 60 OR relative_humidity_pct > 100 OR relative_humidity_pct < 0 OR wet_bulb_c > temperature_c + 0.5
""").collect()[0][0]
print(f"\nImpossible readings that reached silver: {leak}  (expected 0)")
assert leak == 0
