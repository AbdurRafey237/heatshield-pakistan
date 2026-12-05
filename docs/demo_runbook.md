# Live demo runbook (≈ 4 minutes)

**Before the talk (10 min earlier)**
1. Log in to Databricks; open these tabs: the dashboard, the Genie agent "Ask HeatShield",
   *Jobs & Pipelines → heatshield_live_demo*, and *Catalog → heatshield → silver → weather_hourly_quarantine*.
2. Start the SQL warehouse (open the dashboard once) so the first query is not cold.
3. Check the last `heatshield_daily_refresh` run is green.

**On stage**

| Time | Do | Say |
|---|---|---|
| 0:00 | Dashboard → hover the 2024 bar, then filter **City = Jacobabad** | "Every number here is computed by the pipeline from 1.67 million hourly rows. May 2024 is the worst month we have." |
| 0:45 | `heatshield_live_demo` → **Run now** | "A faulty file is arriving — temperatures of 99.9 °C, humidity of 140 %." |
| 1:00 | While it runs: open the pipeline graph from the run | "Auto Loader picks up only the new file; the expectations decide what happens to each row." |
| 2:15 | Task `show_what_was_caught` output, then the quarantine table | "Six impossible readings, six rows in quarantine, each tagged with the rule it broke — and zero reached silver." |
| 2:45 | Task `quality_gate` is green | "The quality gate still passes: bad data was contained, not ignored." |
| 3:00 | Genie: *"Which five heatwaves had the highest heat load?"* | "Anyone can ask the lakehouse a question in English." |
| 3:45 | Back to the dashboard | "Free tier, $0, fully reproducible from the GitHub repo." |

**If something fails**
* Run is slow (cold serverless start): talk through the screenshots in Appendix A of the Supplementary Report (Figures A5–A9) while it finishes.
* Genie is slow: show the same answer from `sql/validation_queries.sql` query 5 / the dashboard table.
* No internet: use the slides' backup screenshots (deck appendix).

The demo is safe to repeat: each run lands one more clearly-named `DEMO_sensor_glitch_*.json` file and adds six
rows to the quarantine table; silver and gold never change.
