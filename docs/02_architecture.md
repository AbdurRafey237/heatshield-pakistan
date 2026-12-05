# Phase 2 · Architecture

![Architecture](images/architecture.png)

## Business question

> **Every day, how close did each major Pakistani city come to the limit of what the human body can
> tolerate in heat — and is a heatwave under way?**

Air temperature alone misses the danger: humid heat stops sweat from evaporating. The **wet-bulb
temperature (Tw)** combines heat and humidity. A Tw of 35 °C is the theoretical survivability limit
(Sherwood & Huber, 2010); laboratory work with young, healthy adults found the real limit closer to
**31 °C** in humid conditions (Vecellio et al., 2022). Jacobabad, one of our cities, is one of the few places
on Earth where weather stations have recorded Tw ≥ 35 °C (Raymond et al., 2020).

## Layers and the exact feature used at each

| Layer | Databricks feature / service | Object(s) |
|---|---|---|
| Source | Open-Meteo Historical Weather API (ERA5), Geocoding API; curated `config/cities.csv` | — |
| Ingestion | Python notebook task in a Lakeflow Job (serverless) | `notebooks/01_ingest_open_meteo.py` |
| Storage — raw | Unity Catalog **volume** | `heatshield.landing.raw` |
| Storage — bronze | Lakeflow pipeline **streaming tables** fed by **Auto Loader** (`read_files`) | `bronze.open_meteo_archive_raw`, `bronze.open_meteo_geocoding_raw` |
| Processing — silver | Streaming tables with **expectations**, a quarantine table, an **AUTO CDC** flow (SCD type 1), materialized views for dimensions | `silver.weather_hourly`, `silver.weather_hourly_validated`, `silver.weather_hourly_quarantine`, `silver.dim_city`, `silver.city_reference` |
| Processing — gold | **Materialized views** (incremental refresh) with window functions | `gold.city_daily_heat`, `gold.city_daily_status`, `gold.city_heat_thresholds`, `gold.heatwave_events`, `gold.city_yearly_summary`, `gold.city_monthly_anomaly`, `gold.city_latest_status` |
| Orchestration | **Lakeflow Job** with parameters and a daily schedule | `heatshield_daily_refresh` |
| Serving | **Serverless SQL warehouse**, **AI/BI dashboard**, **Genie** agent | "HeatShield Pakistan" dashboard, "Ask HeatShield" Genie agent |
| Quality | Pipeline expectations + validation notebook (the last job task) | `ops.dq_results`, `ops.ingest_log` |
| Deployment | **Git folder** + **Declarative Automation Bundle** deployed from the workspace | `databricks.yml`, `resources/*.yml` |

## Data flow, formats and schedule

1. **Ingest (batch)** — the notebook calls the API once per city per year (backfill) or for the last 14 days
   (incremental) and writes each response **byte-for-byte** as JSON into the volume
   (`archive/city=<id>/year=<yyyy>/…json`). Files are written under a temporary `_inprogress_` name and
   renamed when complete so Auto Loader never reads half a file.
2. **Bronze (incremental)** — Auto Loader discovers only new files and stores one row per file: the nested
   `hourly` struct of arrays plus the source path and landing time.
3. **Silver** — `arrays_zip` + `inline` turn nine parallel arrays into one row per city-hour; values are typed;
   two independent metrics are derived (Stull wet-bulb, NOAA heat index); six expectations drop or flag bad
   rows; rejects go to a quarantine table; **AUTO CDC** keeps the newest value per `(city_id, observed_at)`, so
   overlapping incremental windows and ERA5T → ERA5 revisions never duplicate data.
4. **Gold** — daily aggregates, per-city thresholds (95th percentile of daily Tmax, 2015–2024), heatwave
   detection with a *gaps-and-islands* window query (≥ 3 consecutive hot days), yearly and monthly summaries.
5. **Serve** — the dashboard and Genie query gold through the SQL warehouse.

| Format | Where |
|---|---|
| JSON (as received) | landing volume — API responses |
| CSV | landing volume — reference city list |
| Delta | every bronze, silver, gold and ops table |

**Schedule:** batch, daily at **07:30 PKT** (ERA5 is published with a ~5-day delay, so daily is ample);
backfill on demand with `mode=backfill`.

## Security choices

* **No secrets exist.** Open-Meteo is keyless; Databricks code arrives through a public Git folder and is
  deployed from inside the workspace, so no personal access token was ever created.
* **Least privilege by structure:** everything lives in one catalog (`heatshield`) owned by the project user;
  readers would be granted `USE CATALOG` + `SELECT` on `gold` only. Raw data in `landing` is never exposed to
  BI users.
* **Identifiers redacted** from screenshots and docs (workspace URL, workspace ID, e-mail).
* Jobs and pipelines **run as** the deploying user; in a team setting this would be a service principal.

## Naming conventions

| Thing | Convention | Example |
|---|---|---|
| Catalog | project name | `heatshield` |
| Schema | medallion layer or purpose | `landing`, `bronze`, `silver`, `gold`, `ops` |
| Tables | `snake_case`, `<subject>_<grain>` | `weather_hourly`, `city_daily_heat` |
| Raw tables | suffix `_raw` | `open_meteo_archive_raw` |
| Columns | unit suffix | `temperature_c`, `relative_humidity_pct`, `wind_speed_kmh`, `precip_mm` |
| Landing files | Hive-style folders + source + range + UTC run stamp | `city=karachi/year=2015/karachi_2015_20261205T152400Z.json` |
| Jobs / pipelines | `heatshield_<purpose>` | `heatshield_daily_refresh`, `heatshield_medallion` |
| Notebooks | `NN_verb_object` in run order | `01_ingest_open_meteo`, `03_validate` |
