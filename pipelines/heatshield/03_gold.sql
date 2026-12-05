-- =====================================================================================
-- HeatShield Pakistan · GOLD layer (materialized views, refreshed incrementally by the pipeline)
--   city_daily_heat       daily heat-stress metrics per city
--   city_heat_thresholds  each city's own "very hot" threshold (95th percentile, 2015–2024)
--   city_daily_status     daily metrics + hot-day / heatwave flags + stress level
--   heatwave_events       one row per heatwave (≥ 3 consecutive hot days)
--   city_yearly_summary   yearly counts, extremes and population exposure
--   city_monthly_anomaly  monthly mean Tmax vs the city's 2015–2024 normal
--   city_latest_status    the latest complete day for every city (dashboard header)
-- Heat-stress levels use daily maximum wet-bulb temperature (Tw):
--   Normal < 26 °C ≤ Caution < 28 °C ≤ Danger < 31 °C ≤ Extreme
-- 31 °C is close to the limit measured for young, healthy people (Vecellio et al., 2022);
-- 35 °C is the theoretical survivability limit (Sherwood & Huber, 2010).
-- =====================================================================================

CREATE OR REFRESH MATERIALIZED VIEW gold.city_daily_heat
COMMENT 'One row per city per local (PKT) calendar day with temperature, humidity, wet-bulb and heat-index metrics.'
TBLPROPERTIES ('quality' = 'gold')
AS SELECT
  city_id,
  obs_date,
  COUNT(*)                                AS hours_observed,
  ROUND(MAX(temperature_c), 1)            AS tmax_c,
  ROUND(MIN(temperature_c), 1)            AS tmin_c,
  ROUND(AVG(temperature_c), 2)            AS tmean_c,
  ROUND(AVG(relative_humidity_pct), 1)    AS rh_mean_pct,
  ROUND(MAX(wet_bulb_c), 1)               AS wet_bulb_max_c,
  ROUND(MAX(heat_index_c), 1)             AS heat_index_max_c,
  ROUND(MAX(apparent_temperature_c), 1)   AS feels_like_max_c,
  COUNT_IF(wet_bulb_c >= 26)              AS hours_wb_ge_26,
  COUNT_IF(wet_bulb_c >= 28)              AS hours_wb_ge_28,
  COUNT_IF(wet_bulb_c >= 31)              AS hours_wb_ge_31,
  COUNT_IF(temperature_c >= 45)           AS hours_t_ge_45,
  ROUND(SUM(precipitation_mm), 1)         AS precip_mm,
  ROUND(MAX(wind_speed_kmh), 1)           AS wind_max_kmh
FROM silver.weather_hourly
GROUP BY city_id, obs_date;

CREATE OR REFRESH MATERIALIZED VIEW gold.city_heat_thresholds
COMMENT 'Per-city heat thresholds from the 2015–2024 baseline (complete days only). A day is "hot" when Tmax is at or above the city''s own 95th percentile.'
TBLPROPERTIES ('quality' = 'gold')
AS SELECT
  city_id,
  ROUND(percentile(tmax_c, 0.95), 1)          AS tmax_p95_c,
  ROUND(percentile(tmax_c, 0.50), 1)          AS tmax_median_c,
  ROUND(percentile(wet_bulb_max_c, 0.95), 1)  AS wet_bulb_p95_c,
  COUNT(*)                                    AS baseline_days,
  MIN(obs_date)                               AS baseline_start,
  MAX(obs_date)                               AS baseline_end
FROM gold.city_daily_heat
WHERE obs_date BETWEEN DATE'2015-01-01' AND DATE'2024-12-31'
  AND hours_observed = 24
GROUP BY city_id;

CREATE OR REFRESH MATERIALIZED VIEW gold.city_daily_status
COMMENT 'Daily metrics per city with hot-day and heatwave flags (heatwave = 3+ consecutive hot days) and a wet-bulb stress level.'
TBLPROPERTIES ('quality' = 'gold')
AS
WITH flagged AS (
  SELECT d.*, t.tmax_p95_c, d.tmax_c >= t.tmax_p95_c AS is_hot_day
  FROM gold.city_daily_heat d
  JOIN gold.city_heat_thresholds t USING (city_id)
),
runs AS (
  -- gaps-and-islands: consecutive hot days share one run_key (day number minus row number)
  SELECT *,
    CASE WHEN is_hot_day THEN
      date_diff(obs_date, DATE'1970-01-01')
      - row_number() OVER (PARTITION BY city_id, is_hot_day ORDER BY obs_date)
    END AS run_key
  FROM flagged
),
sized AS (
  SELECT *,
    CASE WHEN is_hot_day THEN COUNT(*)      OVER (PARTITION BY city_id, run_key) END AS run_length,
    CASE WHEN is_hot_day THEN MIN(obs_date) OVER (PARTITION BY city_id, run_key) END AS run_start
  FROM runs
)
SELECT
  city_id,
  obs_date,
  year(obs_date)                              AS obs_year,
  month(obs_date)                             AS obs_month,
  hours_observed,
  tmax_c, tmin_c, tmean_c, rh_mean_pct,
  wet_bulb_max_c, heat_index_max_c, feels_like_max_c,
  hours_wb_ge_26, hours_wb_ge_28, hours_wb_ge_31, hours_t_ge_45,
  precip_mm, wind_max_kmh,
  tmax_p95_c,
  ROUND(tmax_c - tmax_p95_c, 1)               AS tmax_excess_c,
  is_hot_day,
  COALESCE(run_length >= 3, false)            AS in_heatwave,
  CASE WHEN run_length >= 3
       THEN concat(city_id, '_', date_format(run_start, 'yyyyMMdd')) END AS heatwave_event_id,
  CASE WHEN wet_bulb_max_c >= 31 THEN 3
       WHEN wet_bulb_max_c >= 28 THEN 2
       WHEN wet_bulb_max_c >= 26 THEN 1
       ELSE 0 END                             AS heat_stress_rank,
  CASE WHEN wet_bulb_max_c >= 31 THEN 'Extreme'
       WHEN wet_bulb_max_c >= 28 THEN 'Danger'
       WHEN wet_bulb_max_c >= 26 THEN 'Caution'
       ELSE 'Normal' END                      AS heat_stress_level
FROM sized;

CREATE OR REFRESH MATERIALIZED VIEW gold.heatwave_events
COMMENT 'One row per heatwave: 3+ consecutive days with Tmax at or above the city''s 95th percentile. heat_load_c_days = sum of daily Tmax excess over the threshold.'
TBLPROPERTIES ('quality' = 'gold')
AS SELECT
  heatwave_event_id,
  s.city_id,
  c.city_name,
  MIN(obs_date)                              AS start_date,
  MAX(obs_date)                              AS end_date,
  COUNT(*)                                   AS duration_days,
  MAX(tmax_c)                                AS peak_tmax_c,
  MAX_BY(obs_date, tmax_c)                   AS peak_date,
  MAX(wet_bulb_max_c)                        AS peak_wet_bulb_c,
  MAX(heat_index_max_c)                      AS peak_heat_index_c,
  ROUND(SUM(tmax_excess_c), 1)               AS heat_load_c_days,
  SUM(hours_wb_ge_28)                        AS hours_wb_ge_28,
  CASE WHEN COUNT(*) >= 7 OR SUM(tmax_excess_c) >= 12 THEN 'Extreme'
       WHEN COUNT(*) >= 5 OR SUM(tmax_excess_c) >= 5  THEN 'Severe'
       ELSE 'Moderate' END                   AS severity
FROM gold.city_daily_status s
JOIN silver.dim_city c USING (city_id)
WHERE in_heatwave
GROUP BY heatwave_event_id, s.city_id, c.city_name;

CREATE OR REFRESH MATERIALIZED VIEW gold.city_yearly_summary
COMMENT 'Per city and year: hot days, heatwaves, extremes, hours of dangerous wet-bulb and population exposure (person-hours with Tw >= 28 °C).'
TBLPROPERTIES ('quality' = 'gold')
AS SELECT
  s.city_id,
  c.city_name,
  c.region,
  s.obs_year,
  COUNT(*)                                            AS days_observed,
  COUNT_IF(is_hot_day)                                AS hot_days,
  COUNT_IF(in_heatwave)                               AS heatwave_days,
  COUNT(DISTINCT heatwave_event_id)                   AS heatwave_events,
  MAX(tmax_c)                                         AS max_tmax_c,
  MAX(wet_bulb_max_c)                                 AS max_wet_bulb_c,
  SUM(hours_wb_ge_26)                                 AS hours_wb_ge_26,
  SUM(hours_wb_ge_28)                                 AS hours_wb_ge_28,
  SUM(hours_wb_ge_31)                                 AS hours_wb_ge_31,
  ROUND(AVG(CASE WHEN obs_month IN (5, 6, 7) THEN tmax_c END), 2) AS mean_tmax_may_jul_c,
  c.population,
  SUM(hours_wb_ge_28) * c.population                  AS person_hours_wb_ge_28
FROM gold.city_daily_status s
JOIN silver.dim_city c USING (city_id)
GROUP BY s.city_id, c.city_name, c.region, s.obs_year, c.population;

CREATE OR REFRESH MATERIALIZED VIEW gold.city_monthly_anomaly
COMMENT 'Monthly mean daily Tmax per city compared with the same month''s 2015–2024 average (anomaly in °C).'
TBLPROPERTIES ('quality' = 'gold')
AS
WITH monthly AS (
  SELECT city_id, obs_year, obs_month,
         AVG(tmax_c) AS mean_tmax_c, MAX(wet_bulb_max_c) AS max_wet_bulb_c, COUNT(*) AS days
  FROM gold.city_daily_status
  GROUP BY city_id, obs_year, obs_month
),
normals AS (
  SELECT city_id, obs_month, AVG(mean_tmax_c) AS normal_tmax_c
  FROM monthly
  WHERE obs_year BETWEEN 2015 AND 2024
  GROUP BY city_id, obs_month
)
SELECT
  m.city_id,
  make_date(m.obs_year, m.obs_month, 1)      AS month_start,
  m.obs_year,
  m.obs_month,
  ROUND(m.mean_tmax_c, 2)                    AS mean_tmax_c,
  ROUND(n.normal_tmax_c, 2)                  AS normal_tmax_c,
  ROUND(m.mean_tmax_c - n.normal_tmax_c, 2)  AS tmax_anomaly_c,
  m.max_wet_bulb_c,
  m.days
FROM monthly m
JOIN normals n USING (city_id, obs_month);

CREATE OR REFRESH MATERIALIZED VIEW gold.city_latest_status
COMMENT 'Latest complete day for every city plus the 7-day maximum wet-bulb: the dashboard header.'
TBLPROPERTIES ('quality' = 'gold')
AS
WITH latest AS (
  SELECT city_id, MAX(obs_date) AS latest_date
  FROM gold.city_daily_status
  WHERE hours_observed = 24
  GROUP BY city_id
),
last7 AS (
  SELECT s.city_id, MAX(s.wet_bulb_max_c) AS wet_bulb_max_7d_c, MAX(s.tmax_c) AS tmax_max_7d_c,
         COUNT_IF(s.in_heatwave) AS heatwave_days_7d
  FROM gold.city_daily_status s
  JOIN latest l ON s.city_id = l.city_id AND s.obs_date > date_sub(l.latest_date, 7)
  GROUP BY s.city_id
)
SELECT
  c.city_id, c.city_name, c.region, c.province, c.latitude, c.longitude, c.population,
  s.obs_date AS latest_date, s.tmax_c, s.wet_bulb_max_c, s.heat_index_max_c,
  s.heat_stress_level, s.heat_stress_rank, s.in_heatwave, s.tmax_p95_c,
  w.wet_bulb_max_7d_c, w.tmax_max_7d_c, w.heatwave_days_7d
FROM latest l
JOIN gold.city_daily_status s ON s.city_id = l.city_id AND s.obs_date = l.latest_date
JOIN silver.dim_city c        ON c.city_id = l.city_id
JOIN last7 w                  ON w.city_id = l.city_id;
