# Phase 3 · Ingest and store

## What happens

`notebooks/01_ingest_open_meteo.py` (task 1 of the job) calls the Open-Meteo APIs and writes every response,
byte-for-byte, into the Unity Catalog volume `heatshield.landing.raw`:

```
/Volumes/heatshield/landing/raw/open_meteo/
├── archive/city=<id>/year=<yyyy>/<id>_<yyyy>_<run_ts>.json          ← backfill, 1 file per city-year
├── archive/city=<id>/year=<yyyy>/<id>_<start>_<end>_<run_ts>.json   ← incremental, last 14 days
├── geocoding/city=<id>/<id>_<run_ts>.json
└── reference/cities_<run_ts>.csv                                     ← copy of config/cities.csv
```

* **Untouched raw copy:** files are never edited or deleted; a new run writes new files. Re-processing from
  scratch is always possible (`full refresh` of the pipeline).
* **Atomic landing:** written as `_inprogress_*` then renamed — Spark ignores names starting with `_`.
* **Audit trail:** every request is a row in `ops.ingest_log` (URL range, HTTP status, bytes, SHA-256, path).
* **Polite and resumable:** 0.5 s between calls; HTTP 429/5xx back off; the free daily quota is detected
  and the run stops cleanly, the next run skips city-years already landed.
* **Pinned model:** `models=era5` keeps one consistent 0.25° dataset for every year.

## Layers

| Layer | Object | Grain |
|---|---|---|
| raw | `landing.raw` volume (JSON/CSV) | 1 file per API response |
| bronze | `bronze.open_meteo_archive_raw`, `bronze.open_meteo_geocoding_raw` | 1 row per file |
| silver | `silver.weather_hourly` (+ `_validated`, `_quarantine`), `silver.dim_city` | 1 row per city-hour / city |
| gold | `gold.*` materialized views | city-day, event, city-year, city-month |

## Confirmation after loading (first backfill, 5 Dec 2026)

| Check | Result |
|---|---|
| Files landed (archive) | **192** (16 cities × 12 years, 2015 → 2026), **93.5 MB** JSON |
| Rows in `bronze.open_meteo_archive_raw` | **192** — one per file, nothing missing |
| Rows in `silver.weather_hourly` | **1,670,864** city-hours, 2015-01-01 00:00 → 2026-11-30 04:00 PKT |
| Hours per city per day | exactly 24 for every complete day (69,632 city-days) |
| Rows dropped as "not yet published" | ~1.8 K (ERA5's ~5-day publication lag) |
| Rows quarantined | 0 |

Sample values, Karachi, 20 June 2015 (peak of the deadly heatwave): daily Tmax **42.3 °C**, mean RH
61.5 %, max wet-bulb 29.1 °C, max heat index 48.5 °C — consistent with the documented 44.8 °C station
reading given ERA5's 25 km grid smoothing.
