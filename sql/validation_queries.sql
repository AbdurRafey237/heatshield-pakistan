-- =====================================================================================
-- HeatShield Pakistan · hand-run validation queries (Phase 5)
-- Run in the Databricks SQL editor against the Serverless Starter Warehouse.
-- The same logic runs automatically in notebooks/03_validate.py after every refresh.
-- =====================================================================================

-- 1) Row counts per layer and city: files in → rows out ---------------------------------
--    Expect: bronze_files = landed files; silver_rows ≈ 24 × days; gold_days = silver_rows / 24.
SELECT c.city_name,
       b.bronze_files,
       s.silver_rows,
       g.gold_days,
       ROUND(s.silver_rows / g.gold_days, 2) AS hours_per_day
FROM heatshield.silver.dim_city c
JOIN (SELECT city_id, COUNT(*) AS bronze_files FROM heatshield.bronze.open_meteo_archive_raw GROUP BY city_id) b USING (city_id)
JOIN (SELECT city_id, COUNT(*) AS silver_rows  FROM heatshield.silver.weather_hourly          GROUP BY city_id) s USING (city_id)
JOIN (SELECT city_id, COUNT(*) AS gold_days    FROM heatshield.gold.city_daily_heat          GROUP BY city_id) g USING (city_id)
ORDER BY c.city_name;

-- 2) Uniqueness and nulls in silver: every value must be 0 -----------------------------
SELECT COUNT(*) - COUNT(DISTINCT city_id, observed_at)                       AS duplicate_city_hours,
       COUNT_IF(temperature_c IS NULL OR relative_humidity_pct IS NULL
                OR wet_bulb_c IS NULL)                                        AS null_measures,
       COUNT_IF(wet_bulb_c > temperature_c + 0.5)                             AS wet_bulb_above_air_temp
FROM heatshield.silver.weather_hourly;

-- 3) Independent re-computation: gold daily maxima must equal a fresh aggregate of silver
SELECT COUNT(*) AS mismatching_city_days        -- expect 0
FROM heatshield.gold.city_daily_heat g
JOIN (SELECT city_id, obs_date,
             ROUND(MAX(temperature_c), 1) AS tmax_c,
             ROUND(MAX(wet_bulb_c), 1)    AS wet_bulb_max_c
      FROM heatshield.silver.weather_hourly
      GROUP BY city_id, obs_date) s USING (city_id, obs_date)
WHERE g.tmax_c <> s.tmax_c OR g.wet_bulb_max_c <> s.wet_bulb_max_c;

-- 4) Physics cross-check: Stull (2011) wet-bulb from T and RH vs the API's wet-bulb ------
--    A mean difference near 0 proves the nine hourly arrays were zipped in the right order.
SELECT ROUND(AVG(abs(wet_bulb_stull_c - wet_bulb_c)), 3) AS mean_abs_diff_c,
       ROUND(MAX(abs(wet_bulb_stull_c - wet_bulb_c)), 2) AS max_abs_diff_c
FROM heatshield.silver.weather_hourly;

-- 5) Business logic against history: the June 2015 Karachi heatwave (deadliest on record in
--    Pakistan, peak 20 June) and the late-May 2024 Sindh heatwave must be detected.
SELECT city_name, start_date, end_date, duration_days, peak_date, peak_tmax_c,
       peak_wet_bulb_c, heat_load_c_days, severity
FROM heatshield.gold.heatwave_events
WHERE (city_id = 'karachi'   AND start_date BETWEEN '2015-06-10' AND '2015-06-25')
   OR (city_id = 'jacobabad' AND start_date BETWEEN '2024-05-15' AND '2024-05-31')
ORDER BY start_date;

-- 6) Quarantine audit: what was rejected and why --------------------------------------
SELECT failed_rule, COUNT(*) AS rows_rejected, MIN(observed_at) AS first_seen, MAX(observed_at) AS last_seen
FROM heatshield.silver.weather_hourly_quarantine
GROUP BY failed_rule;

-- 7) Latest data-quality gate results --------------------------------------------------
SELECT check_group, check_name, severity, passed, observed_value
FROM heatshield.ops.dq_results
WHERE run_id = (SELECT max_by(run_id, checked_at) FROM heatshield.ops.dq_results)
ORDER BY passed, check_group;

-- 8) Time travel: silver as it was at its first version vs now -------------------------
SELECT 'now' AS version, COUNT(*) AS rows FROM heatshield.silver.weather_hourly
UNION ALL
SELECT 'v1', COUNT(*) FROM heatshield.silver.weather_hourly VERSION AS OF 1;
