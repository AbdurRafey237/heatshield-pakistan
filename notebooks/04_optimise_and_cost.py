# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Optimise, secure, cost (Phase 6)
# MAGIC 1. **Storage efficiency** — raw JSON in the landing volume vs Delta in each layer.
# MAGIC 2. **Layout** — files, sizes and clustering of the main tables (`DESCRIBE DETAIL`).
# MAGIC 3. **Query performance** — the same city-month query on silver with and without clustering keys.
# MAGIC 4. **Time travel** — table history, proving every change is versioned and reversible.
# MAGIC 5. **Cost** — serverless usage recorded by Databricks (system tables, if this workspace exposes them).
# MAGIC 6. **Secret scan** — no tokens or keys in any notebook or SQL file of this repository.

# COMMAND ----------

dbutils.widgets.text("catalog", "heatshield", "Catalog")
C = dbutils.widgets.get("catalog")
import os, re, time
import pandas as pd
pd.set_option("display.width", 220)


def show(title, df):
    print(f"\n### {title}\n" + (df.to_string(index=False) if len(df) else "(no rows)"))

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
rows = [("landing (JSON, archive)", raw_files, round(raw_bytes / 1e6, 2))]
for t in ["bronze.open_meteo_archive_raw", "silver.weather_hourly_validated", "silver.weather_hourly",
          "gold.city_daily_heat", "gold.city_daily_status", "gold.heatwave_events"]:
    d = spark.sql(f"DESCRIBE DETAIL {C}.{t}").collect()[0].asDict()
    rows.append((t, d.get("numFiles"), round((d.get("sizeInBytes") or 0) / 1e6, 2)))
sizes = pd.DataFrame(rows, columns=["object", "files", "size_mb"])
show("Storage by layer", sizes)
silver_mb = sizes.loc[sizes.object == "silver.weather_hourly", "size_mb"].iloc[0]
print(f"\nRaw JSON → silver Delta compression: {raw_bytes/1e6:.1f} MB → {silver_mb:.1f} MB "
      f"(×{raw_bytes/1e6/max(silver_mb, 0.01):.1f} smaller, while silver also adds 4 derived columns)")

# COMMAND ----------

# MAGIC %md ## 2 · Table layout

# COMMAND ----------

layout = []
for t in ["silver.weather_hourly", "gold.city_daily_status"]:
    d = spark.sql(f"DESCRIBE DETAIL {C}.{t}").collect()[0].asDict()
    layout.append((t, d.get("format"), d.get("numFiles"), d.get("clusteringColumns"), d.get("partitionColumns")))
show("Layout", pd.DataFrame(layout, columns=["table", "format", "files", "clustering", "partitions"]))

# COMMAND ----------

# MAGIC %md ## 3 · Does clustering help? (one city, one month, from the hourly table)

# COMMAND ----------

spark.sql(f"""CREATE OR REPLACE TABLE {C}.ops.perf_silver_unclustered AS
              SELECT * FROM {C}.silver.weather_hourly""")
spark.sql(f"""CREATE OR REPLACE TABLE {C}.ops.perf_silver_clustered CLUSTER BY (city_id, obs_date) AS
              SELECT * FROM {C}.silver.weather_hourly""")
spark.sql(f"OPTIMIZE {C}.ops.perf_silver_clustered")

Q = """SELECT obs_date, MAX(wet_bulb_c) FROM {t}
       WHERE city_id = 'jacobabad' AND obs_date BETWEEN '2024-05-01' AND '2024-05-31' GROUP BY obs_date"""
perf = []
for name in ["perf_silver_unclustered", "perf_silver_clustered"]:
    timings = []
    for _ in range(3):
        t0 = time.time(); spark.sql(Q.format(t=f"{C}.ops.{name}")).collect(); timings.append(time.time() - t0)
    files = spark.sql(f"DESCRIBE DETAIL {C}.ops.{name}").collect()[0]["numFiles"]
    perf.append((name, files, round(min(timings), 3), round(sum(timings) / 3, 3)))
show("Point query timing (seconds, best / mean of 3)", pd.DataFrame(perf, columns=["table", "files", "best_s", "mean_s"]))
spark.sql(f"DROP TABLE {C}.ops.perf_silver_unclustered")
spark.sql(f"DROP TABLE {C}.ops.perf_silver_clustered")
print("benchmark tables dropped (nothing left behind)")

# COMMAND ----------

# MAGIC %md ## 4 · Time travel

# COMMAND ----------

hist = spark.sql(f"DESCRIBE HISTORY {C}.silver.weather_hourly").select(
    "version", "timestamp", "operation").limit(8).toPandas()
show("silver.weather_hourly history", hist)
v_first = int(hist.version.min())
n_first = spark.sql(f"SELECT COUNT(*) FROM {C}.silver.weather_hourly VERSION AS OF {v_first}").collect()[0][0]
n_now = spark.table(f"{C}.silver.weather_hourly").count()
print(f"\nrows at version {v_first}: {n_first:,} | rows now: {n_now:,}")

# COMMAND ----------

# MAGIC %md ## 5 · Cost — what Databricks metered

# COMMAND ----------

try:
    usage = spark.sql("""
      SELECT billing_origin_product AS product, sku_name, ROUND(SUM(usage_quantity), 3) AS dbus
      FROM system.billing.usage
      WHERE usage_date >= date_sub(current_date(), 30)
      GROUP BY ALL ORDER BY dbus DESC""").toPandas()
    show("DBUs metered in the last 30 days (Free Edition: billed at $0)", usage)
except Exception as e:  # system tables may not be exposed in Free Edition
    print("system.billing.usage not available in this workspace:", type(e).__name__)

# COMMAND ----------

# MAGIC %md ## 6 · Secret scan of the repository

# COMMAND ----------

PATTERNS = {
    "databricks_pat": r"dapi[0-9a-f]{32}",
    "github_token": r"gh[pousr]_[A-Za-z0-9]{36,}",
    "aws_key": r"AKIA[0-9A-Z]{16}",
    "generic_secret": r"(?i)(password|secret|api[_-]?key|token)\s*=\s*['\"][^'\"]{8,}['\"]",
}
repo_root = os.path.abspath("..")
hits = []
for root, _, names in os.walk(repo_root):
    if "/.git" in root:
        continue
    for n in names:
        if n.endswith((".py", ".sql", ".yml", ".yaml", ".md", ".json", ".csv", ".tex")):
            p = os.path.join(root, n)
            try:
                text = open(p, encoding="utf-8", errors="ignore").read()
            except Exception:
                continue
            for label, rx in PATTERNS.items():
                if re.search(rx, text):
                    hits.append((p.replace(repo_root, ""), label))
print("secret-scan hits:", hits if hits else "none ✅")
