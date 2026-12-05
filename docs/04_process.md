# Phase 4 · Process and transform

All transformation logic is declarative SQL in one **Lakeflow Spark Declarative Pipeline**
(`pipelines/heatshield/*.sql`, pipeline `heatshield_medallion`, serverless, triggered).

## Cleaning

| Problem in the raw JSON | Fix |
|---|---|
| Nine parallel arrays per file instead of rows | `LATERAL VIEW inline(arrays_zip(...))` → one row per city-hour |
| Times are strings (`2015-06-20T14:00`) | `to_timestamp`, plus `obs_date` / `obs_hour` |
| Humidity arrives as integers, others as decimals | schema hints force `DOUBLE` for every measure |
| Recent hours are `null` (not yet published) | expectation `value_published` drops them; next run fills them |
| Overlapping incremental windows & ERA5T revisions → duplicates | **AUTO CDC** keyed on `(city_id, observed_at)`, sequenced by `(landed_at, source_file)` |
| Wrong city from the geocoder (Hyderabad, India) | `countryCode=PK` at ingest; `dim_city` keeps the newest response per city |
| Impossible values | 5 expectations drop them; a quarantine table keeps them with the rule they broke |

## Expectations (data-quality rules inside the pipeline)

| Table | Rule | Action |
|---|---|---|
| bronze.open_meteo_archive_raw | `has_hourly_payload`, `city_from_path` | warn |
| silver.weather_hourly_validated | `value_published`, `timestamp_parsed`, `temperature_plausible` (−40…60 °C), `humidity_plausible` (0…100 %), `wet_bulb_le_dry_bulb` | drop row |
| silver.weather_hourly_validated | `stull_agrees_with_source` (|Stull − API| ≤ 2 °C) | warn |
| silver.dim_city | `has_coordinates` | fail update |

## Business logic

* **Derived metrics:** Stull (2011) wet-bulb from T and RH (an independent cross-check), NOAA heat index
  (Rothfusz regression with NWS adjustments).
* **Daily aggregation:** Tmax/Tmin/mean, max wet-bulb, hours with Tw ≥ 26/28/31 °C, hours ≥ 45 °C, rain, wind.
* **City-specific thresholds:** 95th percentile of daily Tmax over 2015–2024 — Quetta's "very hot" (35.9 °C)
  is not Sibi's (46.0 °C).
* **Heatwave detection (window functions):** gaps-and-islands —
  `date_diff(obs_date, '1970-01-01') − row_number() OVER (PARTITION BY city_id, is_hot_day ORDER BY obs_date)`
  is constant within a run of consecutive hot days; runs of ≥ 3 days become events with duration, peak and
  **heat load** (Σ Tmax − threshold).
* **Stress levels** from daily max wet-bulb: Normal < 26 ≤ Caution < 28 ≤ Danger < 31 ≤ Extreme.
* **Exposure:** hours with Tw ≥ 28 °C × city population → person-hours.
* **Anomalies:** monthly mean Tmax minus that city-month's 2015–2024 normal.

## Platform features used

Auto Loader (`read_files` in streaming tables) · streaming tables · materialized views (incremental refresh
where possible) · expectations · AUTO CDC (SCD 1) · Unity Catalog multi-schema publishing · pipeline
configuration variables (`${landing_path}`) · serverless compute · Lakeflow Jobs (task graph, parameters,
schedule) · Declarative Automation Bundles.

## Automation

`heatshield_daily_refresh` (Lakeflow Job): `ingest_open_meteo → refresh_lakehouse → validate_outputs`,
**daily 07:30 PKT**, parameters `mode`, `start_date`, `lookback_days`, `max_requests`, `catalog`,
`max_concurrent_runs: 1`. The same job runs the backfill (`mode=backfill`).
