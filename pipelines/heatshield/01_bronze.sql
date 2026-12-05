-- =====================================================================================
-- HeatShield Pakistan · Lakeflow Spark Declarative Pipeline · BRONZE layer
-- Raw API responses, loaded incrementally from the Unity Catalog landing volume with
-- Auto Loader (read_files in a streaming table). One row per landed file, no parsing yet.
-- ${landing_path} is set in the pipeline configuration (see resources/heatshield.pipeline.yml).
-- =====================================================================================

CREATE OR REFRESH STREAMING TABLE bronze.open_meteo_archive_raw (
  CONSTRAINT has_hourly_payload EXPECT (hourly IS NOT NULL),
  CONSTRAINT city_from_path     EXPECT (city_id <> '')
)
COMMENT 'Raw Open-Meteo ERA5 hourly responses exactly as landed (one row per file), loaded incrementally by Auto Loader.'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT
  regexp_extract(_metadata.file_path, 'city=([a-z_]+)', 1) AS city_id,
  latitude,
  longitude,
  elevation,
  timezone,
  utc_offset_seconds,
  generationtime_ms,
  hourly_units,
  hourly,
  _rescued_data,
  _metadata.file_path              AS source_file,
  _metadata.file_modification_time AS landed_at,
  current_timestamp()              AS bronze_loaded_at
FROM STREAM read_files(
  '${landing_path}/archive/',
  format => 'json',
  schemaHints => 'latitude DOUBLE, longitude DOUBLE, elevation DOUBLE, utc_offset_seconds INT, generationtime_ms DOUBLE, hourly STRUCT<time: ARRAY<STRING>, temperature_2m: ARRAY<DOUBLE>, relative_humidity_2m: ARRAY<DOUBLE>, dew_point_2m: ARRAY<DOUBLE>, apparent_temperature: ARRAY<DOUBLE>, wet_bulb_temperature_2m: ARRAY<DOUBLE>, wind_speed_10m: ARRAY<DOUBLE>, shortwave_radiation: ARRAY<DOUBLE>, precipitation: ARRAY<DOUBLE>>'
);

CREATE OR REFRESH STREAMING TABLE bronze.open_meteo_geocoding_raw
COMMENT 'Raw Open-Meteo geocoding responses (GeoNames-based) for each monitored city.'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT
  regexp_extract(_metadata.file_path, 'city=([a-z_]+)', 1) AS city_id,
  results,
  generationtime_ms,
  _metadata.file_path              AS source_file,
  _metadata.file_modification_time AS landed_at
FROM STREAM read_files('${landing_path}/geocoding/', format => 'json');
