-- =====================================================================================
-- HeatShield Pakistan · SILVER layer
-- Clean, typed, validated, de-duplicated data.
--   city_reference / dim_city        reference data (curated list + geocoder)
--   weather_hourly_exploded_v        bronze arrays → one row per city-hour (+ derived metrics)
--   weather_hourly_validated         append-only log of rows that passed every expectation
--   weather_hourly_quarantine        rows that failed a range/physics rule (kept for audit)
--   weather_hourly                   current value per city-hour via AUTO CDC (SCD type 1)
-- =====================================================================================

-- ---------- Reference data -----------------------------------------------------------

CREATE OR REFRESH MATERIALIZED VIEW silver.city_reference
COMMENT 'Curated list of monitored cities (latest landed copy of config/cities.csv).'
AS
WITH ranked AS (
  SELECT
    city_id, query_name, region, priority,
    row_number() OVER (PARTITION BY city_id ORDER BY _metadata.file_modification_time DESC) AS rn
  FROM read_files('${landing_path}/reference/', format => 'csv', header => true)
)
SELECT city_id, query_name AS city_name, region, CAST(priority AS INT) AS priority
FROM ranked
WHERE rn = 1;

CREATE OR REFRESH MATERIALIZED VIEW silver.dim_city (
  CONSTRAINT has_coordinates EXPECT (latitude IS NOT NULL AND longitude IS NOT NULL) ON VIOLATION FAIL UPDATE
)
COMMENT 'One row per monitored city: name, region, province, coordinates, elevation and GeoNames population.'
TBLPROPERTIES ('quality' = 'silver')
AS
WITH geo AS (
  SELECT city_id, results[0] AS r,
         row_number() OVER (PARTITION BY city_id ORDER BY landed_at DESC) AS rn
  FROM bronze.open_meteo_geocoding_raw
)
SELECT
  c.city_id,
  c.city_name,
  c.region,
  g.r.admin1       AS province,
  g.r.latitude     AS latitude,
  g.r.longitude    AS longitude,
  g.r.elevation    AS elevation_m,
  g.r.population   AS population,
  g.r.id           AS geonames_id,
  c.priority
FROM silver.city_reference c
JOIN geo g ON g.city_id = c.city_id AND g.rn = 1;

-- ---------- Hourly weather -----------------------------------------------------------

CREATE TEMPORARY VIEW weather_hourly_exploded_v
COMMENT 'Bronze payload exploded to one row per city-hour, with derived heat-stress metrics.'
AS
WITH zipped AS (
  SELECT
    b.city_id, b.latitude AS grid_latitude, b.longitude AS grid_longitude, b.source_file, b.landed_at,
    time_local, temperature_c, relative_humidity_pct, dew_point_c, apparent_temperature_c,
    wet_bulb_c, wind_speed_kmh, shortwave_radiation_wm2, precipitation_mm
  FROM STREAM(bronze.open_meteo_archive_raw) b
  LATERAL VIEW inline(arrays_zip(
      b.hourly.time, b.hourly.temperature_2m, b.hourly.relative_humidity_2m, b.hourly.dew_point_2m,
      b.hourly.apparent_temperature, b.hourly.wet_bulb_temperature_2m, b.hourly.wind_speed_10m,
      b.hourly.shortwave_radiation, b.hourly.precipitation)) h
    AS time_local, temperature_c, relative_humidity_pct, dew_point_c, apparent_temperature_c,
       wet_bulb_c, wind_speed_kmh, shortwave_radiation_wm2, precipitation_mm
),
typed AS (
  SELECT
    *,
    -- Times are requested in Asia/Karachi (PKT = UTC+5, no daylight saving), so they are local.
    to_timestamp(time_local, "yyyy-MM-dd'T'HH:mm") AS observed_at,
    temperature_c * 9 / 5 + 32                    AS t_f
  FROM zipped
),
heat AS (
  SELECT
    *,
    -- NOAA heat index (Rothfusz regression with NWS adjustments), computed in °F.
    CASE
      WHEN 0.5 * (t_f + 61.0 + (t_f - 68.0) * 1.2 + relative_humidity_pct * 0.094) < 80
        THEN 0.5 * (t_f + 61.0 + (t_f - 68.0) * 1.2 + relative_humidity_pct * 0.094)
      ELSE
        -42.379 + 2.04901523 * t_f + 10.14333127 * relative_humidity_pct
        - 0.22475541 * t_f * relative_humidity_pct - 0.00683783 * t_f * t_f
        - 0.05481717 * relative_humidity_pct * relative_humidity_pct
        + 0.00122874 * t_f * t_f * relative_humidity_pct
        + 0.00085282 * t_f * relative_humidity_pct * relative_humidity_pct
        - 0.00000199 * t_f * t_f * relative_humidity_pct * relative_humidity_pct
        - CASE WHEN relative_humidity_pct < 13 AND t_f BETWEEN 80 AND 112
               THEN ((13 - relative_humidity_pct) / 4) * sqrt((17 - abs(t_f - 95)) / 17) ELSE 0 END
        + CASE WHEN relative_humidity_pct > 85 AND t_f BETWEEN 80 AND 87
               THEN ((relative_humidity_pct - 85) / 10) * ((87 - t_f) / 5) ELSE 0 END
    END AS heat_index_f
  FROM typed
)
SELECT
  city_id,
  observed_at,
  CAST(observed_at AS DATE)                AS obs_date,
  hour(observed_at)                        AS obs_hour,
  temperature_c,
  relative_humidity_pct,
  dew_point_c,
  apparent_temperature_c,
  wet_bulb_c,
  -- Independent wet-bulb estimate (Stull 2011) used to cross-check the source and the array alignment.
  ROUND(
    temperature_c * atan(0.151977 * sqrt(relative_humidity_pct + 8.313659))
    + atan(temperature_c + relative_humidity_pct)
    - atan(relative_humidity_pct - 1.676331)
    + 0.00391838 * pow(relative_humidity_pct, 1.5) * atan(0.023101 * relative_humidity_pct)
    - 4.686035, 2)                         AS wet_bulb_stull_c,
  ROUND((heat_index_f - 32) * 5 / 9, 2)    AS heat_index_c,
  wind_speed_kmh,
  shortwave_radiation_wm2,
  precipitation_mm,
  grid_latitude,
  grid_longitude,
  source_file,
  landed_at
FROM heat;

CREATE OR REFRESH STREAMING TABLE silver.weather_hourly_validated (
  CONSTRAINT value_published          EXPECT (temperature_c IS NOT NULL AND relative_humidity_pct IS NOT NULL AND wet_bulb_c IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT timestamp_parsed         EXPECT (observed_at IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT temperature_plausible    EXPECT (temperature_c BETWEEN -40 AND 60) ON VIOLATION DROP ROW,
  CONSTRAINT humidity_plausible       EXPECT (relative_humidity_pct BETWEEN 0 AND 100) ON VIOLATION DROP ROW,
  CONSTRAINT wet_bulb_le_dry_bulb     EXPECT (wet_bulb_c <= temperature_c + 0.5) ON VIOLATION DROP ROW,
  CONSTRAINT stull_agrees_with_source EXPECT (abs(wet_bulb_stull_c - wet_bulb_c) <= 2.0)
)
COMMENT 'Append-only log of every city-hour that passed validation, exactly as each landed file reported it.'
TBLPROPERTIES ('quality' = 'silver')
AS SELECT * FROM STREAM(weather_hourly_exploded_v);

CREATE OR REFRESH STREAMING TABLE silver.weather_hourly_quarantine
COMMENT 'City-hours that failed a range or physics rule. Kept for inspection, never used downstream.'
TBLPROPERTIES ('quality' = 'quarantine')
AS SELECT
  CASE
    WHEN observed_at IS NULL                                THEN 'timestamp_parsed'
    WHEN NOT (temperature_c BETWEEN -40 AND 60)             THEN 'temperature_plausible'
    WHEN NOT (relative_humidity_pct BETWEEN 0 AND 100)      THEN 'humidity_plausible'
    WHEN wet_bulb_c > temperature_c + 0.5                   THEN 'wet_bulb_le_dry_bulb'
  END AS failed_rule,
  *
FROM STREAM(weather_hourly_exploded_v)
WHERE observed_at IS NULL
   OR NOT (temperature_c BETWEEN -40 AND 60)
   OR NOT (relative_humidity_pct BETWEEN 0 AND 100)
   OR wet_bulb_c > temperature_c + 0.5;

CREATE OR REFRESH STREAMING TABLE silver.weather_hourly
COMMENT 'Current best value for every city-hour (SCD type 1). Later landings overwrite earlier ones, so ERA5T preliminary values replaced by final ERA5 and overlapping incremental windows never create duplicates.'
TBLPROPERTIES ('quality' = 'silver');

CREATE FLOW weather_hourly_upsert AS AUTO CDC INTO silver.weather_hourly
FROM STREAM(silver.weather_hourly_validated)
KEYS (city_id, observed_at)
SEQUENCE BY STRUCT(landed_at, source_file)
STORED AS SCD TYPE 1;
