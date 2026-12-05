# Data dictionary

All objects live in Unity Catalog catalog **`heatshield`**. Times are local Pakistan time (PKT, UTC+5, no DST).

## Landing (volume `landing.raw`)

| Path | Format | Content |
|---|---|---|
| `open_meteo/archive/city=<id>/year=<yyyy>/*.json` | JSON | Open-Meteo `/v1/archive` response: `latitude`, `longitude`, `elevation`, `timezone`, `hourly_units`, `hourly{time[], temperature_2m[], relative_humidity_2m[], dew_point_2m[], apparent_temperature[], wet_bulb_temperature_2m[], wind_speed_10m[], shortwave_radiation[], precipitation[]}` |
| `open_meteo/geocoding/city=<id>/*.json` | JSON | Open-Meteo `/v1/search` response (`results[0]` = the city) |
| `open_meteo/reference/cities_*.csv` | CSV | `city_id, query_name, region, priority` |

## Bronze

| Table | Grain | Key columns |
|---|---|---|
| `bronze.open_meteo_archive_raw` (streaming table) | 1 row per landed file | `city_id`, raw payload columns, `_rescued_data`, `source_file`, `landed_at`, `bronze_loaded_at` |
| `bronze.open_meteo_geocoding_raw` (streaming table) | 1 row per landed file | `city_id`, `results`, `source_file`, `landed_at` |

## Silver

### `silver.weather_hourly` (streaming table, AUTO CDC SCD 1) — 1 row per `(city_id, observed_at)`

| Column | Type | Unit / meaning |
|---|---|---|
| city_id | string | e.g. `karachi` |
| observed_at | timestamp | hour, PKT |
| obs_date, obs_hour | date, int | derived from `observed_at` |
| temperature_c | double | air temperature at 2 m, °C |
| relative_humidity_pct | double | % |
| dew_point_c | double | °C |
| apparent_temperature_c | double | °C ("feels like", from the source) |
| wet_bulb_c | double | wet-bulb temperature at 2 m from the source, °C |
| wet_bulb_stull_c | double | wet-bulb from Stull (2011), °C — independent check |
| heat_index_c | double | NOAA heat index (Rothfusz + NWS adjustments), °C |
| wind_speed_kmh | double | 10 m wind, km/h |
| shortwave_radiation_wm2 | double | W/m² |
| precipitation_mm | double | mm in the hour |
| grid_latitude, grid_longitude | double | ERA5 grid cell actually used |
| source_file, landed_at | string, timestamp | lineage |

`silver.weather_hourly_validated` has the same columns (append-only, all versions);
`silver.weather_hourly_quarantine` adds `failed_rule`.

### `silver.dim_city` (materialized view) — 1 row per city

`city_id`, `city_name`, `region` (Coastal / Sindh plains / Punjab plains / Balochistan / North), `province`,
`latitude`, `longitude`, `elevation_m`, `population` (GeoNames), `geonames_id`, `priority`.

## Gold (materialized views)

| View | Grain | Main columns |
|---|---|---|
| `city_daily_heat` | city-day | `hours_observed`, `tmax_c`, `tmin_c`, `tmean_c`, `rh_mean_pct`, `wet_bulb_max_c`, `heat_index_max_c`, `feels_like_max_c`, `hours_wb_ge_26/28/31`, `hours_t_ge_45`, `precip_mm`, `wind_max_kmh` |
| `city_heat_thresholds` | city | `tmax_p95_c`, `tmax_median_c`, `wet_bulb_p95_c`, `baseline_days`, `baseline_start/end` (2015–2024) |
| `city_daily_status` | city-day | daily metrics + `tmax_p95_c`, `tmax_excess_c`, `is_hot_day`, `in_heatwave`, `heatwave_event_id`, `heat_stress_rank` (0–3), `heat_stress_level` |
| `heatwave_events` | event | `heatwave_event_id`, `city_name`, `start_date`, `end_date`, `duration_days`, `peak_tmax_c`, `peak_date`, `peak_wet_bulb_c`, `peak_heat_index_c`, `heat_load_c_days`, `hours_wb_ge_28`, `severity` |
| `city_yearly_summary` | city-year | `hot_days`, `heatwave_days`, `heatwave_events`, `max_tmax_c`, `max_wet_bulb_c`, `hours_wb_ge_26/28/31`, `mean_tmax_may_jul_c`, `population`, `person_hours_wb_ge_28` |
| `city_monthly_anomaly` | city-month | `month_start`, `mean_tmax_c`, `normal_tmax_c`, `tmax_anomaly_c`, `max_wet_bulb_c`, `days` |
| `city_latest_status` | city | latest complete day + 7-day max wet-bulb, `in_heatwave`, coordinates, population |

### Definitions

* **Hot day:** `tmax_c ≥ tmax_p95_c` (the city's own 95th percentile, 2015–2024).
* **Heatwave:** ≥ 3 consecutive hot days. **Heat load** = Σ (Tmax − threshold) over the event.
* **Severity:** Extreme if ≥ 7 days or heat load ≥ 12 °C·days; Severe if ≥ 5 days or ≥ 5 °C·days; else Moderate.
* **Stress level** (daily max wet-bulb): Normal < 26 °C ≤ Caution < 28 °C ≤ Danger < 31 °C ≤ Extreme.

## Ops

| Table | Content |
|---|---|
| `ops.ingest_log` | one row per API request: run, endpoint, date range, HTTP status, bytes, SHA-256, file path, status |
| `ops.dq_results` | one row per check per validation run: group, severity, observed value, passed |
