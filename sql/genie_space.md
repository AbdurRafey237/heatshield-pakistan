# Genie agent: "Ask HeatShield"

Natural-language Q&A over the gold layer, served by the Serverless Starter Warehouse.

## Tables added to the agent

* `heatshield.gold.city_daily_status`
* `heatshield.gold.heatwave_events`
* `heatshield.gold.city_yearly_summary`
* `heatshield.gold.city_monthly_anomaly`
* `heatshield.gold.city_latest_status`
* `heatshield.silver.dim_city`

## General instructions (pasted into the agent)

```text
You answer questions about heat stress in 16 Pakistani cities using ERA5 reanalysis weather data.
- Wet-bulb temperature (wet_bulb_max_c, Tw) combines heat and humidity. Levels: Normal < 26 °C,
  Caution 26–28 °C, Danger 28–31 °C, Extreme >= 31 °C.
- A "hot day" is a day whose Tmax is at or above the city's own 95th percentile (tmax_p95_c, 2015–2024).
- A "heatwave" is 3 or more consecutive hot days; one row per heatwave is in heatwave_events.
- heat_load_c_days = sum over the heatwave of (Tmax − threshold); use it to rank severity.
- Dates are local Pakistan time (PKT). Always show city_name, not city_id.
- When asked about "most dangerous" or "worst" heat, prefer wet-bulb over air temperature and say so.
- Data starts on 2015-01-01; ERA5 is published about 5 days late.
```

## Sample questions (saved in the agent)

1. Which five heatwaves had the highest heat load, and in which cities?
2. How many hours with wet-bulb ≥ 28 °C did Karachi have each year?
3. Compare the peak wet-bulb temperature in Jacobabad and Karachi in June 2015.
4. Which region has had the most heatwave days since 2020?
5. Is May getting hotter in Jacobabad? Show the monthly anomaly for every May.
6. What is the current heat stress level in every city?
