# Phase 6 · Optimise, secure, cost and shut down

Numbers below come from `notebooks/04_optimise_and_cost.py` (job `heatshield_reports`).

## Performance and storage

| Object | Files | Size | Rows |
|---|---|---|---|
| Landing JSON (as received) | 192 | 93.5 MB | — |
| Bronze as Delta | 1 | 13.2 MB (**7.1× smaller**) | 192 |
| Silver as Delta | 1 | 25.7 MB (**3.6× smaller** than the raw JSON, with 4 extra columns) | 1,670,864 |
| Gold daily as Delta | 1 | 0.9 MB | 69,632 |

* **File format:** columnar Delta/Parquet with compression is far smaller than JSON and lets queries read only
  the columns they need.
* **Partitioning vs clustering:** no Hive partitions — at 1.7 M rows that would create hundreds of tiny files.
  A liquid-clustered copy (`CLUSTER BY (city_id, obs_date)`) answered a one-city/one-month query in 0.67 s
  vs 0.70 s unclustered (≈ 5 %). The data fits in one file, so there is little to skip; clustering pays off
  as history grows, and can be added without rewriting the pipeline.
* **Compute size:** everything is serverless; the SQL warehouse is the Free Edition 2X-Small and stops itself
  when idle. Full backfill: 12 min; a daily incremental run touches only 16 new files.
* **Incremental by design:** Auto Loader reads only new files; AUTO CDC merges only changed keys.

## Security review

* No API keys, passwords or tokens exist in the project (Open-Meteo is keyless; Databricks deployment
  happens inside the workspace). Automated secret scan of the repository: **23 files, 0 hits**.
* Screenshots: e-mail address, workspace URL and workspace ID are replaced or not shown.
* Least privilege plan for real users: `USE CATALOG heatshield` + `USE SCHEMA gold` + `SELECT` on gold only.
* Bundle warns that `/Workspace/Shared/.bundle` is writable by all workspace users. Acceptable on a single-user
  Free Edition workspace; in a team it would move to a service principal's folder.

## Cost record

Databricks Free Edition is billed at **$0**; usage is still metered. `system.billing.usage` (last 30 days, at
21:05 PKT on 5 Dec 2026 — billing data lags by a few hours, so later job/pipeline usage was still arriving):

| Product | DBUs |
|---|---|
| Interactive (notebooks) | 1.032 |
| Default storage | 0.232 |
| Predictive optimisation | 0.219 |
| Genie | 0.098 |
| Networking | 0.000 |

| Resource | Cost | Kept? |
|---|---|---|
| Lakeflow pipeline `heatshield_medallion` | $0 (serverless, Free Edition quota) | Kept — runs only when the job triggers it |
| Job `heatshield_daily_refresh` | $0 | Kept with its schedule **until the presentation**, then paused (`pause_status: PAUSED`) |
| Jobs `heatshield_reports`, `heatshield_live_demo` | $0 | Kept, unscheduled (run on demand) |
| SQL warehouse (Serverless Starter, 2X-Small) | $0 | Auto-stops when idle |
| Storage (~150 MB incl. Delta copies) | $0 | Kept |
| Benchmark tables (`ops.perf_*`, `ops.tmp_size_*`) | — | **Dropped** automatically |
| Open-Meteo API | $0 (non-commercial, < 10 000 calls/day) | — |

## What went wrong and how it was fixed

| # | Problem | Fix |
|---|---|---|
| 1 | Open-Meteo's default `best_match` switches to a 9 km model from 2017 → a break in the time series | Pinned `models=era5` |
| 2 | ERA5-Land (finer grid) has no wind, radiation or apparent temperature in this API | Used ERA5 (0.25°); resolution is a stated limitation |
| 3 | Free API quota is per IP and the test machine's shared IP hit "Daily API request limit exceeded" after five calls | Ingest detects the 429 reason, logs it, stops cleanly and resumes next run |
| 4 | Auto Loader inferred humidity as BIGINT (API sends integers) | `schemaHints` force DOUBLE for every measure |
| 5 | Geocoder returned Hyderabad (India) and Sibiu (Romania) | `countryCode=PK` |
| 6 | Half-written files could be read by Auto Loader | Write `_inprogress_*`, then rename |
| 7 | Bundle warning: `development` pipeline property deprecated | Removed |
| 8 | Opening a notebook inside the Git folder added an environment header → merge conflict on the next pull | Discarded local changes; code is only edited in Git and run from the deployed bundle via jobs |
| 9 | An interactive serverless notebook waited indefinitely for compute | Ran the notebooks as tasks of a `heatshield_reports` job instead |
| 10 | `DESCRIBE DETAIL` / `VERSION AS OF` are not allowed on pipeline-managed tables | Sizes measured on temporary Delta copies; time travel shown on `ops.ingest_log` |
| 11 | `ORDER BY MIN(col)` after a window function failed (`UNRESOLVED_COLUMN`) | Group and order by the rank column |
| 12 | Dashboard table rendered "no fields selected"; 70 K-point line chart was truncated | Full column spec; aggregated the line chart to monthly peaks |
| 13 | A double click queued a duplicate run | Cancelled it; `max_concurrent_runs: 1` prevents overlap |
