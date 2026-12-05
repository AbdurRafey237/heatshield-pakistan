# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Ingest — Open-Meteo → Unity Catalog landing volume
# MAGIC
# MAGIC Pulls hourly ERA5 reanalysis weather for every city in `config/cities.csv` and writes each API
# MAGIC response **byte-for-byte** into `/Volumes/<catalog>/landing/raw/open_meteo/…`. Nothing is parsed or
# MAGIC changed here: the landing zone is the untouched raw copy, and Auto Loader picks the files up later.
# MAGIC
# MAGIC | Mode | What it fetches | File layout |
# MAGIC |---|---|---|
# MAGIC | `backfill` | one request per city per calendar year since `start_date` (skips city-years already landed) | `archive/city=<id>/year=<yyyy>/<id>_<yyyy>_<run_ts>.json` |
# MAGIC | `incremental` | the last `lookback_days` days per city (overlap is intentional: ERA5T preliminary values get revised) | `archive/city=<id>/year=<yyyy>/<id>_<start>_<end>_<run_ts>.json` |
# MAGIC
# MAGIC Every request is recorded in `<catalog>.ops.ingest_log` (URL, status, bytes, SHA-256, file path).
# MAGIC The source is public and keyless, so no secrets are needed anywhere.

# COMMAND ----------

dbutils.widgets.dropdown("mode", "incremental", ["backfill", "incremental"], "Mode")
dbutils.widgets.text("catalog", "heatshield", "Catalog")
dbutils.widgets.text("start_date", "2015-01-01", "Backfill start date")
dbutils.widgets.text("lookback_days", "14", "Incremental look-back (days)")
dbutils.widgets.text("cities", "all", "Cities (comma-separated ids or 'all')")
dbutils.widgets.text("max_requests", "400", "Max API requests this run")

MODE = dbutils.widgets.get("mode")
CATALOG = dbutils.widgets.get("catalog")
START_DATE = dbutils.widgets.get("start_date")
LOOKBACK_DAYS = int(dbutils.widgets.get("lookback_days"))
CITY_FILTER = dbutils.widgets.get("cities").strip().lower()
MAX_REQUESTS = int(dbutils.widgets.get("max_requests"))

# COMMAND ----------

import csv
import datetime as dt
import hashlib
import json
import os
import time
import uuid

import requests

LANDING = f"/Volumes/{CATALOG}/landing/raw/open_meteo"
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
GEOCODE_URL = "https://geocoding-api.open-meteo.com/v1/search"
HOURLY_VARS = [
    "temperature_2m", "relative_humidity_2m", "dew_point_2m", "apparent_temperature",
    "wet_bulb_temperature_2m", "wind_speed_10m", "shortwave_radiation", "precipitation",
]
MODEL = "era5"          # pinned: 'best_match' would splice in a 9 km model from 2017 and break the time series
TIMEZONE = "Asia/Karachi"

RUN_ID = uuid.uuid4().hex[:12]
RUN_TS = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
TODAY = dt.date.today()

with open("../config/cities.csv", newline="") as f:
    CITIES = sorted(csv.DictReader(f), key=lambda r: int(r["priority"]))
if CITY_FILTER != "all":
    wanted = {c.strip() for c in CITY_FILTER.split(",")}
    CITIES = [c for c in CITIES if c["city_id"] in wanted]

print(f"run {RUN_ID} | mode={MODE} | {len(CITIES)} cities | landing={LANDING}")

# COMMAND ----------

# MAGIC %md ## Helpers: polite HTTP with back-off, atomic writes, ingest log

# COMMAND ----------

session = requests.Session()
session.headers["User-Agent"] = "heatshield-pakistan/1.0 (student data-engineering project)"
_requests_made = 0


class QuotaExhausted(Exception):
    """Open-Meteo hourly/daily free quota reached: stop cleanly and resume on the next run."""


def fetch(url: str, params: dict, tries: int = 6) -> requests.Response:
    global _requests_made
    for attempt in range(1, tries + 1):
        _requests_made += 1
        try:
            r = session.get(url, params=params, timeout=120)
        except requests.RequestException as e:
            wait = 5 * attempt
            print(f"  network error ({type(e).__name__}); retry {attempt}/{tries} in {wait}s")
            time.sleep(wait)
            continue
        if r.status_code == 200:
            return r
        reason = ""
        try:
            reason = r.json().get("reason", "")
        except ValueError:
            pass
        if r.status_code == 429:
            if "Minutely" in reason:
                print("  minutely limit hit; sleeping 65s")
                time.sleep(65)
                continue
            raise QuotaExhausted(reason or "HTTP 429")
        if r.status_code >= 500:
            wait = 10 * attempt
            print(f"  HTTP {r.status_code}; retry {attempt}/{tries} in {wait}s")
            time.sleep(wait)
            continue
        raise RuntimeError(f"HTTP {r.status_code} for {r.url}: {reason or r.text[:200]}")
    raise RuntimeError(f"giving up after {tries} attempts: {url}")


def land(rel_path: str, content: bytes) -> str:
    """Write raw bytes to the landing volume atomically.

    Spark/Auto Loader ignore files whose names start with '_', so the file is written under a
    temporary '_inprogress_' name and renamed only once it is complete.
    """
    final_path = f"{LANDING}/{rel_path}"
    folder, name = os.path.split(final_path)
    os.makedirs(folder, exist_ok=True)
    tmp_path = os.path.join(folder, f"_inprogress_{name}")
    with open(tmp_path, "wb") as f:
        f.write(content)
    os.rename(tmp_path, final_path)
    return final_path


LOG_ROWS = []


def log(**row):
    base = dict(run_id=RUN_ID, mode=MODE, logged_at=dt.datetime.now(dt.timezone.utc))
    LOG_ROWS.append({**base, **row})


spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.ops.ingest_log (
  run_id STRING, mode STRING, logged_at TIMESTAMP, city_id STRING, endpoint STRING,
  start_date DATE, end_date DATE, http_status INT, bytes BIGINT, sha256 STRING,
  file_path STRING, status STRING, message STRING)
COMMENT 'One row per API request made by the ingestion notebook.'
""")

# COMMAND ----------

# MAGIC %md ## 1 · Reference data: our city list + geocoding (coordinates, province, population)

# COMMAND ----------

# Land a copy of the curated city list so the pipeline reads every input from the landing zone.
with open("../config/cities.csv", "rb") as f:
    land(f"reference/cities_{RUN_TS}.csv", f.read())

already_geocoded = {
    r.city_id for r in spark.sql(
        f"SELECT DISTINCT city_id FROM {CATALOG}.ops.ingest_log WHERE endpoint='geocoding' AND status='ok'"
    ).collect()
}

# Re-use coordinates the pipeline already published, so incremental runs make no geocoding calls.
COORDS = {}
if MODE == "incremental" and spark.catalog.tableExists(f"{CATALOG}.silver.dim_city"):
    COORDS = {r.city_id: (r.latitude, r.longitude)
              for r in spark.table(f"{CATALOG}.silver.dim_city").select("city_id", "latitude", "longitude").collect()}

for c in CITIES:
    cid = c["city_id"]
    if cid in COORDS:
        continue
    params = {"name": c["query_name"], "count": 1, "countryCode": "PK", "language": "en", "format": "json"}
    r = fetch(GEOCODE_URL, params)
    body = r.content
    top = (r.json().get("results") or [None])[0]
    if not top:
        raise RuntimeError(f"geocoder returned no Pakistani match for {c['query_name']}")
    COORDS[cid] = (top["latitude"], top["longitude"])
    if cid not in already_geocoded or MODE == "backfill":
        path = land(f"geocoding/city={cid}/{cid}_{RUN_TS}.json", body)
        log(city_id=cid, endpoint="geocoding", start_date=None, end_date=None, http_status=200,
            bytes=len(body), sha256=hashlib.sha256(body).hexdigest(), file_path=path, status="ok", message=None)
print(f"geocoded {len(COORDS)} cities")

# COMMAND ----------

# MAGIC %md ## 2 · Weather: build the list of requests

# COMMAND ----------

last_available = TODAY - dt.timedelta(days=1)
units = []  # (city_id, start, end, relative path)
if MODE == "backfill":
    landed = {
        (r.city_id, r.start_date.year) for r in spark.sql(f"""
          SELECT city_id, start_date FROM {CATALOG}.ops.ingest_log
          WHERE endpoint='archive' AND mode='backfill' AND status='ok'
            AND month(end_date) = 12 AND day(end_date) = 31      -- complete calendar years only
        """).collect()
    }
    first_year = dt.date.fromisoformat(START_DATE).year
    for year in range(TODAY.year, first_year - 1, -1):        # newest first: most useful data lands first
        for c in CITIES:
            start = max(dt.date(year, 1, 1), dt.date.fromisoformat(START_DATE))
            end = min(dt.date(year, 12, 31), last_available)
            if (c["city_id"], year) in landed and year < TODAY.year:
                continue
            units.append((c["city_id"], start, end,
                          f"archive/city={c['city_id']}/year={year}/{c['city_id']}_{year}_{RUN_TS}.json"))
else:
    start = TODAY - dt.timedelta(days=LOOKBACK_DAYS)
    for c in CITIES:
        units.append((c["city_id"], start, last_available,
                      f"archive/city={c['city_id']}/year={last_available.year}/"
                      f"{c['city_id']}_{start:%Y%m%d}_{last_available:%Y%m%d}_{RUN_TS}.json"))

print(f"{len(units)} requests planned (cap {MAX_REQUESTS})")

# COMMAND ----------

# MAGIC %md ## 3 · Weather: fetch and land

# COMMAND ----------

stopped_reason = None
landed_files = 0
for i, (cid, start, end, rel) in enumerate(units[:MAX_REQUESTS], 1):
    lat, lon = COORDS[cid]
    params = {
        "latitude": lat, "longitude": lon,
        "start_date": start.isoformat(), "end_date": end.isoformat(),
        "hourly": ",".join(HOURLY_VARS), "timezone": TIMEZONE, "models": MODEL,
    }
    try:
        r = fetch(ARCHIVE_URL, params)
    except QuotaExhausted as e:
        stopped_reason = f"quota: {e}"
        log(city_id=cid, endpoint="archive", start_date=start, end_date=end, http_status=429, bytes=0,
            sha256=None, file_path=None, status="quota_exhausted", message=str(e)[:500])
        print(f"stopping early ({e}); the next run resumes from here")
        break
    body = r.content
    path = land(rel, body)
    landed_files += 1
    log(city_id=cid, endpoint="archive", start_date=start, end_date=end, http_status=r.status_code,
        bytes=len(body), sha256=hashlib.sha256(body).hexdigest(), file_path=path, status="ok", message=None)
    if i % 10 == 0 or i == len(units):
        print(f"  {i}/{len(units)} landed (last: {cid} {start}..{end}, {len(body)/1e3:.0f} kB)")
    time.sleep(0.5)  # be polite to a free public API

# COMMAND ----------

# MAGIC %md ## 4 · Write the ingest log and summarise

# COMMAND ----------

from pyspark.sql import types as T

LOG_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType()), T.StructField("mode", T.StringType()),
    T.StructField("logged_at", T.TimestampType()), T.StructField("city_id", T.StringType()),
    T.StructField("endpoint", T.StringType()), T.StructField("start_date", T.DateType()),
    T.StructField("end_date", T.DateType()), T.StructField("http_status", T.IntegerType()),
    T.StructField("bytes", T.LongType()), T.StructField("sha256", T.StringType()),
    T.StructField("file_path", T.StringType()), T.StructField("status", T.StringType()),
    T.StructField("message", T.StringType()),
])
if LOG_ROWS:
    (spark.createDataFrame([tuple(r.get(f.name) for f in LOG_SCHEMA) for r in LOG_ROWS], LOG_SCHEMA)
          .write.mode("append").saveAsTable(f"{CATALOG}.ops.ingest_log"))

summary = {
    "run_id": RUN_ID, "mode": MODE, "requests_made": _requests_made,
    "weather_files_landed": landed_files, "planned": len(units),
    "stopped_reason": stopped_reason,
    "remaining": max(0, len(units) - landed_files) if MODE == "backfill" else 0,
}
print(json.dumps(summary, indent=2))
dbutils.notebook.exit(json.dumps(summary))
