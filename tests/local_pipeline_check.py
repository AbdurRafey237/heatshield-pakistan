"""Run the pipeline SQL locally in plain Spark (batch) against a landed sample file.

This is a smoke test for the transformation logic only: streaming tables become temp views,
STREAM(...) becomes a batch read, and the AUTO CDC flow is replaced by an equivalent
"latest landing wins" de-duplication. Usage:
    python tests/local_pipeline_check.py <folder with archive/city=<id>/year=<yyyy>/*.json>
"""
import re
import sys
from pathlib import Path

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
landing = sys.argv[1]
spark = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
         .config("spark.sql.ansi.enabled", "true").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# --- bronze stand-ins -------------------------------------------------------------------
spark.read.json(f"{landing}/archive/").selectExpr(
    "regexp_extract(_metadata.file_path, 'city=([a-z_]+)', 1) AS city_id", "latitude", "longitude",
    "hourly", "_metadata.file_path AS source_file", "_metadata.file_modification_time AS landed_at",
).createOrReplaceTempView("bronze_open_meteo_archive_raw")
spark.createDataFrame([("karachi", "Karachi", "Coastal", "Sindh", 24.86, 67.01, 8.0, 11624219, 1, 1)],
                      "city_id string, city_name string, region string, province string, latitude double, "
                      "longitude double, elevation_m double, population long, geonames_id long, priority int"
                      ).createOrReplaceTempView("silver_dim_city")


def localise(sql: str) -> str:
    sql = re.sub(r"--[^\n]*", "", sql)
    sql = re.sub(r"\b(bronze|silver|gold)\.", r"\1_", sql)
    sql = re.sub(r"STREAM\(([^)]+)\)", r"\1", sql)
    return sql


def run_statements(path: Path, skip=()):
    text = localise(path.read_text())
    for stmt in [s.strip() for s in text.split(";") if s.strip()]:
        m = re.match(r"CREATE (?:OR REFRESH (?:STREAMING TABLE|MATERIALIZED VIEW)|TEMPORARY VIEW)\s+(\w+)", stmt)
        split = re.search(r"\n\s*AS\s", stmt)
        if not m or m.group(1) in skip or not split:
            continue
        name = m.group(1)
        body = stmt[split.end():]
        spark.sql(f"CREATE OR REPLACE TEMP VIEW {name} AS {body}")
        print(f"ok  {name:40s} rows={spark.table(name).count()}")


run_statements(ROOT / "pipelines/heatshield/02_silver.sql", skip={"silver_city_reference", "silver_dim_city"})
# AUTO CDC stand-in: latest landing wins per (city_id, observed_at)
spark.sql("""CREATE OR REPLACE TEMP VIEW silver_weather_hourly AS
  SELECT * EXCEPT (rn) FROM (SELECT *, row_number() OVER (PARTITION BY city_id, observed_at
         ORDER BY landed_at DESC, source_file DESC) rn FROM silver_weather_hourly_validated) WHERE rn = 1""")
run_statements(ROOT / "pipelines/heatshield/03_gold.sql")

print("\n--- checks ---")
spark.sql("""SELECT count(*) n, count(DISTINCT city_id, observed_at) n_keys,
  round(avg(abs(wet_bulb_stull_c - wet_bulb_c)), 3) mean_abs_stull_diff,
  max(abs(wet_bulb_stull_c - wet_bulb_c)) max_stull_diff, max(heat_index_c) max_hi, max(wet_bulb_c) max_wb
  FROM silver_weather_hourly""").show()
spark.sql("SELECT * FROM gold_city_heat_thresholds").show()
spark.sql("SELECT heatwave_event_id, start_date, end_date, duration_days, peak_tmax_c, peak_wet_bulb_c, heat_load_c_days, severity FROM gold_heatwave_events ORDER BY start_date").show(50, False)
spark.sql("SELECT * FROM gold_city_yearly_summary").show(truncate=False)
spark.sql("SELECT heat_stress_level, count(*) FROM gold_city_daily_status GROUP BY 1").show()
spark.sql("SELECT obs_date,tmax_c,wet_bulb_max_c,heat_index_max_c,is_hot_day,in_heatwave FROM gold_city_daily_status WHERE obs_date BETWEEN '2015-06-15' AND '2015-06-30' ORDER BY obs_date").show(20)
spark.sql("SELECT * FROM gold_city_latest_status").show(truncate=False)
