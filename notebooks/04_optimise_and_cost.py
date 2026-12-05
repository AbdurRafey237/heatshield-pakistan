# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Optimise, secure, cost (Phase 6)
# MAGIC 1. **Storage efficiency** — raw JSON in the landing volume vs the same data as Delta.
# MAGIC 2. **Object types** — which objects are streaming tables, materialized views and plain Delta tables.
# MAGIC 3. **Query performance** — one city-month query on hourly data, unclustered vs liquid-clustered.
# MAGIC 4. **Time travel** — table history, proving every change is versioned and reversible.
# MAGIC 5. **Cost** — serverless usage recorded by Databricks (system tables, if this workspace exposes them).
# MAGIC 6. **Secret scan** — no tokens or keys in any file of this repository.
# MAGIC
# MAGIC Pipeline-managed objects (streaming tables, materialized views) do not allow `DESCRIBE DETAIL`, so
# MAGIC sizes are measured on temporary Delta copies that are dropped at the end.

# COMMAND ----------

dbutils.widgets.text("catalog", "heatshield", "Catalog")
C = dbutils.widgets.get("catalog")
import os, re, time
import pandas as pd
pd.set_option("display.width", 220)
REPORT = []


def show(title, df):
    block = f"### {title}\n" + (df.to_string(index=False) if len(df) else "(no rows)")
    REPORT.append(block)
    print("\n" + block)


def note(text):
    REPORT.append(text)
    print(text)


def detail(table):
    d = spark.sql(f"DESCRIBE DETAIL {table}").collect()[0].asDict()
    return d.get("numFiles"), round((d.get("sizeInBytes") or 0) / 1e6, 2), d.get("clusteringColumns")

# COMMAND ----------

# MAGIC %md ## 1 · Raw JSON vs Delta

# COMMAND ----------

def folder_bytes(path):
    total, files = 0, 0
    for root, _, names in os.walk(path):
        for n in names:
            total += os.path.getsize(os.path.join(root, n)); files += 1
    return total, files

raw_bytes, raw_files = folder_bytes(f"/Volumes/{C}/landing/raw/open_meteo/archive")
copies = {
    "bronze (1 row / file)": f"SELECT * FROM {C}.bronze.open_meteo_archive_raw",
    "silver (1 row / city-hour)": f"SELECT * FROM {C}.silver.weather_hourly",
    "gold daily (1 row / city-day)": f"SELECT * FROM {C}.gold.city_daily_status",
}
rows = [("landing JSON (as received)", raw_files, round(raw_bytes / 1e6, 2), None)]
for i, (label, q) in enumerate(copies.items()):
    tmp = f"{C}.ops.tmp_size_{i}"
    try:
        spark.sql(f"CREATE OR REPLACE TABLE {tmp} AS {q}")
        files, mb, _ = detail(tmp)
        rows.append((label + " as Delta", files, mb, spark.table(tmp).count()))
    except Exception as e:
        rows.append((label, None, None, f"error: {type(e).__name__}"))
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {tmp}")
sizes = pd.DataFrame(rows, columns=["object", "files", "size_mb", "rows"])
show("Storage: raw JSON vs Delta (Parquet + zstd/snappy)", sizes)
silver_mb = sizes.loc[sizes.object.str.startswith("silver"), "size_mb"].iloc[0]
if silver_mb:
    note(f"Raw JSON → silver Delta: {raw_bytes/1e6:.1f} MB → {silver_mb:.1f} MB "
         f"({raw_bytes/1e6/silver_mb:.1f}× smaller, although silver adds 4 derived columns and lineage).")

# COMMAND ----------

# MAGIC %md ## 2 · What kind of object is each table?

# COMMAND ----------

kinds = spark.sql(f"""
  SELECT table_schema, table_name, table_type, data_source_format
  FROM {C}.information_schema.tables
  WHERE table_schema IN ('bronze', 'silver', 'gold', 'ops')
  ORDER BY table_schema, table_name""").toPandas()
show("Objects in the catalog", kinds)

# COMMAND ----------

# MAGIC %md ## 3 · Does liquid clustering help a point query?

# COMMAND ----------

spark.sql(f"CREATE OR REPLACE TABLE {C}.ops.perf_unclustered AS SELECT * FROM {C}.silver.weather_hourly ORDER BY observed_at")
spark.sql(f"""CREATE OR REPLACE TABLE {C}.ops.perf_clustered CLUSTER BY (city_id, obs_date) AS
              SELECT * FROM {C}.silver.weather_hourly""")
spark.sql(f"OPTIMIZE {C}.ops.perf_clustered")

Q = """SELECT obs_date, MAX(wet_bulb_c) AS wb FROM {t}
       WHERE city_id = 'jacobabad' AND obs_date BETWEEN '2024-05-01' AND '2024-05-31' GROUP BY obs_date"""
perf = []
for name in ["perf_unclustered", "perf_clustered"]:
    t = f"{C}.ops.{name}"
    timings = []
    for _ in range(3):
        t0 = time.time(); spark.sql(Q.format(t=t)).collect(); timings.append(time.time() - t0)
    files, mb, clustering = detail(t)
    perf.append((name, files, mb, str(clustering), round(min(timings), 3), round(sum(timings) / 3, 3)))
show("Point query (Jacobabad, May 2024) — seconds", pd.DataFrame(
    perf, columns=["table", "files", "size_mb", "clustering", "best_s", "mean_s"]))
for name in ["perf_unclustered", "perf_clustered"]:
    spark.sql(f"DROP TABLE IF EXISTS {C}.ops.{name}")
note("Benchmark tables dropped (nothing left behind).")

# COMMAND ----------

# MAGIC %md ## 4 · Time travel

# COMMAND ----------

for table in [f"{C}.silver.weather_hourly", f"{C}.ops.ingest_log"]:
    try:
        hist = spark.sql(f"DESCRIBE HISTORY {table}").select("version", "timestamp", "operation").limit(8).toPandas()
        show(f"History of {table}", hist)
        v0 = int(hist.version.min())
        n0 = spark.sql(f"SELECT COUNT(*) FROM {table} VERSION AS OF {v0}").collect()[0][0]
        note(f"{table}: {n0:,} rows at version {v0}, {spark.table(table).count():,} rows now.")
        break
    except Exception as e:
        note(f"{table}: history not available here ({type(e).__name__}); trying the next table.")

# COMMAND ----------

# MAGIC %md ## 5 · Cost — what Databricks metered

# COMMAND ----------

try:
    usage = spark.sql("""
      SELECT billing_origin_product AS product, ROUND(SUM(usage_quantity), 3) AS dbus
      FROM system.billing.usage
      WHERE usage_date >= date_sub(current_date(), 30)
      GROUP BY ALL ORDER BY dbus DESC""").toPandas()
    show("DBUs metered in the last 30 days (Free Edition is billed at $0)", usage)
except Exception as e:  # system tables may not be exposed in Free Edition
    note(f"system.billing.usage is not available in this workspace ({type(e).__name__}).")

# COMMAND ----------

# MAGIC %md ## 6 · Secret scan of the repository

# COMMAND ----------

PATTERNS = {
    "databricks_pat": r"dapi[0-9a-f]{32}",
    "github_token": r"gh[pousr]_[A-Za-z0-9]{36,}",
    "aws_key": r"AKIA[0-9A-Z]{16}",
    "assigned_secret": r"(?i)\b(password|secret|api_?key|token)\b\s*[:=]\s*['\"][A-Za-z0-9_\-]{12,}['\"]",
}
repo_root = os.path.abspath("..")
hits, scanned = [], 0
for root, _, names in os.walk(repo_root):
    if "/.git" in root:
        continue
    for n in names:
        if n.endswith((".py", ".sql", ".yml", ".yaml", ".md", ".json", ".csv", ".tex")):
            p = os.path.join(root, n); scanned += 1
            text = open(p, encoding="utf-8", errors="ignore").read()
            for label, rx in PATTERNS.items():
                if re.search(rx, text) and not p.endswith("04_optimise_and_cost.py"):
                    hits.append((p.replace(repo_root, ""), label))
note(f"Secret scan: {scanned} files scanned, hits: {hits if hits else 'none'}")

# COMMAND ----------

full = "\n\n".join(REPORT)
print(full)
dbutils.notebook.exit(full[:60000])
