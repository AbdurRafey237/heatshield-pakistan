# Phase 5 · Serve and validate

## How results are exposed

| Consumer | Interface | What they get |
|---|---|---|
| Decision-makers | **AI/BI dashboard** "HeatShield Pakistan — heat stress monitor" (bundle resource, `dashboards/heatshield.lvdash.json`) | KPI tiles, monthly peak wet-bulb by city, heatwave days per year, dangerous-hours ranking, heat calendar, Tmax anomalies, most severe heatwaves, latest status, population exposure; filters for city, region and dates |
| Anyone | **Genie agent "Ask HeatShield"** over 7 gold/silver tables with written instructions (`sql/genie_space.md`) | Plain-English questions answered with SQL |
| Analysts | **Curated gold tables** in Unity Catalog via the SQL warehouse | `gold.heatwave_events`, `gold.city_daily_status`, … |

## Proof the output is correct

The job's last task (`notebooks/03_validate.py`) runs **14 checks** after every refresh, writes them to
`ops.dq_results` and fails the run if any error-level check fails. Hand-run versions are in
`sql/validation_queries.sql`.

| # | Check | Group | Result (5 Dec 2026) |
|---|---|---|---|
| 1 | Every landed file reached bronze | completeness | 0 missing ✅ |
| 2 | Every city has gold rows | completeness | 0 missing ✅ |
| 3 | Hourly series has no gaps | completeness | 0 cities with gaps ✅ |
| 4 | One row per city-hour in silver | uniqueness | 0 duplicates ✅ |
| 5 | One row per city-day in gold | uniqueness | 0 duplicates ✅ |
| 6 | No nulls in keys/measures | validity | 0 ✅ |
| 7 | Wet-bulb never above air temperature | validity | 0 violations ✅ |
| 8 | Quarantine rate < 1 % | validity | 0.0 % ✅ |
| 9 | Stull wet-bulb agrees with source (mean abs diff < 0.3 °C) | accuracy | **0.053 °C** ✅ |
| 10 | Σ gold hours = silver rows | accuracy | difference 0 ✅ |
| 11 | Gold daily maxima recompute exactly from silver | accuracy | 0 mismatches ✅ |
| 12 | June 2015 Karachi heatwave detected | business logic | event 18–23 Jun 2015 ✅ |
| 13 | Late-May 2024 Sindh heatwave detected (Jacobabad) | business logic | event 15–31 May 2024 ✅ |
| 14 | Data is fresh (≤ 10 days old) | freshness | 5 days ✅ |

**Extra cross-check:** the Genie agent's answer to "Which five heatwaves had the highest heat load?" matched
the hand-written SQL row for row (Multan 2024, Gwadar 2017, Turbat 2017, Nawabshah 2024, D.I. Khan 2024).

**External sanity checks:** the highest ERA5 temperature in the whole dataset — Turbat, 53.5 °C during the
28–29 May 2017 event — is within 0.2 °C of the WMO-verified station record of 53.7 °C (±0.4 °C) at Turbat on
28 May 2017. The Karachi event peaks on 20 June 2015, the day the station recorded 44.8 °C.

## End-to-end from a clean state

The first run (5 Dec 2026, run ID ending …1536) started from an empty catalog — no landing files, no
tables — and completed `ingest → pipeline → validate` in **12 min 14 s** (ingest 9 m 48 s for 192 API
calls, pipeline 1 m 52 s, validation 32 s), reading 22.5 M rows and writing 3.5 M.
To repeat it: drop the `heatshield` catalog, run `00_setup`, deploy the bundle, run the job with
`mode=backfill`.
