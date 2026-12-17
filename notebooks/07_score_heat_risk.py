# Databricks notebook source
# MAGIC %md
# MAGIC # 07 · Score tomorrow's heat risk with the champion model
# MAGIC
# MAGIC Loads whichever model version holds the `champion` alias in Unity Catalog, builds the same
# MAGIC features from the latest seven complete days of every city, and writes tomorrow's predicted
# MAGIC peak wet-bulb and heat-stress level to `<catalog>.ml.next_day_heat_risk`. Every prediction is
# MAGIC also appended to `ml.prediction_log`, and `ml.prediction_skill` compares past predictions with
# MAGIC what actually happened once ERA5 catches up.

# COMMAND ----------

# MAGIC %pip install -q "scikit-learn>=1.4,<1.7" "mlflow>=2.16,<3"

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("catalog", "heatshield", "Catalog")
CATALOG = dbutils.widgets.get("catalog")
MODEL_NAME = f"{CATALOG}.ml.next_day_wet_bulb"

import datetime as dt
import json

import mlflow
import mlflow.sklearn
import numpy as np
import pandas as pd
from mlflow.tracking import MlflowClient

mlflow.set_registry_uri("databricks-uc")

BASE_COLS = ["wet_bulb_max_c", "tmax_c", "tmin_c", "tmean_c", "rh_mean_pct", "heat_index_max_c",
             "precip_mm", "wind_max_kmh", "hours_wb_ge_26"]


def build_features(daily: pd.DataFrame) -> pd.DataFrame:
    """Identical to notebook 06: features known at the end of day t."""
    d = daily.sort_values(["city_id", "obs_date"]).copy()
    d["obs_date"] = pd.to_datetime(d["obs_date"])
    g = d.groupby("city_id", group_keys=False)
    for c in BASE_COLS:
        for lag in (1, 2):
            d[f"{c}_lag{lag}"] = g[c].shift(lag)
    for c in ["wet_bulb_max_c", "tmax_c", "rh_mean_pct"]:
        d[f"{c}_mean7"] = g[c].transform(lambda s: s.rolling(7, min_periods=7).mean())
        d[f"{c}_max7"] = g[c].transform(lambda s: s.rolling(7, min_periods=7).max())
    d["wet_bulb_change_1d"] = d["wet_bulb_max_c"] - d["wet_bulb_max_c_lag1"]
    d["tmax_excess_c"] = d["tmax_c"] - d["tmax_p95_c"]
    doy = d["obs_date"].dt.dayofyear
    d["season_sin"] = np.sin(2 * np.pi * doy / 365.25)
    d["season_cos"] = np.cos(2 * np.pi * doy / 365.25)
    d["in_heatwave_today"] = d["in_heatwave"].astype(float)
    d["target_date"] = d["obs_date"] + pd.Timedelta(days=1)
    gap = (d["obs_date"] - g["obs_date"].shift(6)).dt.days
    d["window_ok"] = gap == 6
    return d


NUMERIC = (BASE_COLS + [f"{c}_lag{l}" for c in BASE_COLS for l in (1, 2)]
           + [f"{c}_{s}" for c in ["wet_bulb_max_c", "tmax_c", "rh_mean_pct"] for s in ("mean7", "max7")]
           + ["wet_bulb_change_1d", "tmax_excess_c", "tmax_p95_c", "season_sin", "season_cos", "in_heatwave_today"])
FEATURES = ["city_id"] + NUMERIC


def level(tw):
    return np.select([tw >= 31, tw >= 28, tw >= 26], ["Extreme", "Danger", "Caution"], "Normal")

# COMMAND ----------

daily = spark.sql(f"""
  SELECT city_id, obs_date, wet_bulb_max_c, tmax_c, tmin_c, tmean_c, rh_mean_pct, heat_index_max_c,
         precip_mm, wind_max_kmh, hours_wb_ge_26, tmax_p95_c, in_heatwave
  FROM {CATALOG}.gold.city_daily_status
  WHERE hours_observed = 24 AND obs_date >= date_sub(current_date(), 60)
""").toPandas()
feat = build_features(daily)
latest = feat[feat["window_ok"]].sort_values("obs_date").groupby("city_id").tail(1).copy()
latest[NUMERIC] = latest[NUMERIC].astype(float)

client = MlflowClient()
champ = client.get_model_version_by_alias(MODEL_NAME, "champion")
model = mlflow.sklearn.load_model(f"models:/{MODEL_NAME}@champion")
latest["predicted_wet_bulb_max_c"] = model.predict(latest[FEATURES]).round(2)
latest["predicted_level"] = level(latest["predicted_wet_bulb_max_c"].values)
latest["today_level"] = level(latest["wet_bulb_max_c"].values)

names = spark.table(f"{CATALOG}.silver.dim_city").select("city_id", "city_name", "region").toPandas()
out = (latest.merge(names, on="city_id")
       [["city_id", "city_name", "region", "obs_date", "target_date", "wet_bulb_max_c", "today_level",
         "predicted_wet_bulb_max_c", "predicted_level"]]
       .rename(columns={"obs_date": "based_on_date", "wet_bulb_max_c": "today_wet_bulb_max_c"}))
out["model_version"] = int(champ.version)
out["scored_at"] = dt.datetime.now(dt.timezone.utc)
out = out.sort_values("predicted_wet_bulb_max_c", ascending=False)
display(out)

sdf = spark.createDataFrame(out)
sdf.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.ml.next_day_heat_risk")
sdf.write.mode("append").option("mergeSchema", "true").saveAsTable(f"{CATALOG}.ml.prediction_log")

# COMMAND ----------

# live skill: once ERA5 has the predicted day, compare prediction with reality
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.ml.prediction_skill
COMMENT 'Each logged prediction next to the observed peak wet-bulb once ERA5 has that day.'
AS SELECT p.city_id, p.city_name, p.target_date, p.model_version, p.scored_at,
          p.predicted_wet_bulb_max_c, s.wet_bulb_max_c AS actual_wet_bulb_max_c,
          ROUND(ABS(p.predicted_wet_bulb_max_c - s.wet_bulb_max_c), 2) AS abs_error_c,
          p.predicted_level, s.heat_stress_level AS actual_level
FROM {CATALOG}.ml.prediction_log p
JOIN {CATALOG}.gold.city_daily_status s
  ON s.city_id = p.city_id AND s.obs_date = CAST(p.target_date AS DATE) AND s.hours_observed = 24
""")

dbutils.notebook.exit(json.dumps({"champion_version": int(champ.version), "cities_scored": int(len(out)),
                                  "based_on": str(out["based_on_date"].max().date())}))
