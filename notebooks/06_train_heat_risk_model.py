# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Train the next-day heat-risk model (champion / challenger)
# MAGIC
# MAGIC Learns to predict **tomorrow's peak wet-bulb temperature** for every city from the last seven
# MAGIC days of gold data, then turns it into tomorrow's heat-stress level (Normal, Caution, Danger,
# MAGIC Extreme). This adds a machine-learning layer on top of the existing lakehouse; nothing upstream
# MAGIC changes.
# MAGIC
# MAGIC | Step | What happens |
# MAGIC |---|---|
# MAGIC | Features | 7 days of history per city: lags, rolling means, day-to-day change, season, the city's own heat threshold |
# MAGIC | Split by time | train 2015–2022, validate 2023, test 2024 onwards (never shuffled: no peeking at the future) |
# MAGIC | Baseline | persistence ("tomorrow = today"), the standard bar a weather model has to beat |
# MAGIC | Tracking | every run is an MLflow run with parameters, metrics and the model artefact |
# MAGIC | Registry | the model is registered in Unity Catalog as `<catalog>.ml.next_day_wet_bulb` |
# MAGIC | Promotion | the new version (challenger) only takes the `champion` alias if it beats the current champion on the same test days |

# COMMAND ----------

# MAGIC %pip install -q "scikit-learn>=1.4,<1.7" "mlflow>=2.16,<3"

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("catalog", "heatshield", "Catalog")
CATALOG = dbutils.widgets.get("catalog")
MODEL_NAME = f"{CATALOG}.ml.next_day_wet_bulb"
EXPERIMENT = "/Shared/heatshield_heat_risk_model"
TRAIN_END, VALID_END = "2022-12-31", "2023-12-31"

import datetime as dt
import json

import mlflow
import mlflow.sklearn
import numpy as np
import pandas as pd
from mlflow.models import infer_signature
from mlflow.tracking import MlflowClient
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.inspection import permutation_importance
from sklearn.metrics import f1_score, mean_absolute_error, mean_squared_error, precision_score, recall_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.ml COMMENT 'Machine-learning layer: next-day heat-risk model, its evaluations and predictions'")
mlflow.set_registry_uri("databricks-uc")
mlflow.set_experiment(EXPERIMENT)

# COMMAND ----------

# MAGIC %md ## 1 · Features (the same function is used for scoring in notebook 07)

# COMMAND ----------

BASE_COLS = ["wet_bulb_max_c", "tmax_c", "tmin_c", "tmean_c", "rh_mean_pct", "heat_index_max_c",
             "precip_mm", "wind_max_kmh", "hours_wb_ge_26"]


def build_features(daily: pd.DataFrame) -> pd.DataFrame:
    """One row per city and day t, with features known at the end of day t and the target for day t + 1."""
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
    # target: tomorrow's peak wet-bulb, only when tomorrow is the very next calendar day
    nxt_date = g["obs_date"].shift(-1)
    d["target_date"] = d["obs_date"] + pd.Timedelta(days=1)
    d["target_wet_bulb_max_c"] = np.where(nxt_date == d["target_date"], g["wet_bulb_max_c"].shift(-1), np.nan)
    # the 7-day window must also be unbroken
    gap = (d["obs_date"] - g["obs_date"].shift(6)).dt.days
    d["window_ok"] = gap == 6
    return d


NUMERIC = (BASE_COLS + [f"{c}_lag{l}" for c in BASE_COLS for l in (1, 2)]
           + [f"{c}_{s}" for c in ["wet_bulb_max_c", "tmax_c", "rh_mean_pct"] for s in ("mean7", "max7")]
           + ["wet_bulb_change_1d", "tmax_excess_c", "tmax_p95_c", "season_sin", "season_cos", "in_heatwave_today"])
FEATURES = ["city_id"] + NUMERIC


def level(tw):
    return np.select([tw >= 31, tw >= 28, tw >= 26], ["Extreme", "Danger", "Caution"], "Normal")


daily = spark.sql(f"""
  SELECT city_id, obs_date, wet_bulb_max_c, tmax_c, tmin_c, tmean_c, rh_mean_pct, heat_index_max_c,
         precip_mm, wind_max_kmh, hours_wb_ge_26, tmax_p95_c, in_heatwave
  FROM {CATALOG}.gold.city_daily_status
  WHERE hours_observed = 24
""").toPandas()
feat = build_features(daily)
data = feat[feat["window_ok"] & feat["target_wet_bulb_max_c"].notna()].copy()
data[NUMERIC] = data[NUMERIC].astype(float)

train = data[data["obs_date"] <= TRAIN_END]
valid = data[(data["obs_date"] > TRAIN_END) & (data["obs_date"] <= VALID_END)]
test = data[data["obs_date"] > VALID_END]
print(f"rows: train {len(train):,}  validate {len(valid):,}  test {len(test):,}  features {len(FEATURES)}")

# COMMAND ----------

# MAGIC %md ## 2 · Model and baseline

# COMMAND ----------

PARAMS = dict(learning_rate=0.05, max_iter=600, max_leaf_nodes=31, min_samples_leaf=40,
              l2_regularization=1.0, early_stopping=True, validation_fraction=0.1, n_iter_no_change=30,
              random_state=42)


def make_model():
    pre = ColumnTransformer([("city", OneHotEncoder(handle_unknown="ignore", sparse_output=False), ["city_id"])],
                            remainder="passthrough")
    return Pipeline([("prep", pre), ("gbm", HistGradientBoostingRegressor(**PARAMS))])


def scores(y_true, y_pred, prefix):
    hot = (y_true >= 28)
    pred_hot = (y_pred >= 28)
    return {
        f"{prefix}_mae": float(mean_absolute_error(y_true, y_pred)),
        f"{prefix}_rmse": float(np.sqrt(mean_squared_error(y_true, y_pred))),
        f"{prefix}_danger_precision": float(precision_score(hot, pred_hot, zero_division=0)),
        f"{prefix}_danger_recall": float(recall_score(hot, pred_hot, zero_division=0)),
        f"{prefix}_danger_f1": float(f1_score(hot, pred_hot, zero_division=0)),
        f"{prefix}_level_accuracy": float(np.mean(level(y_true) == level(y_pred))),
    }


# validation: train on 2015–2022, check on 2023
m_val = make_model().fit(train[FEATURES], train["target_wet_bulb_max_c"])
val_metrics = scores(valid["target_wet_bulb_max_c"].values, m_val.predict(valid[FEATURES]), "valid")
val_metrics.update({k.replace("valid", "valid_persistence"): v for k, v in
                    scores(valid["target_wet_bulb_max_c"].values, valid["wet_bulb_max_c"].values, "valid").items()})

# final challenger: train on 2015–2023, test on 2024 onwards (never seen in training or tuning)
fit_set = pd.concat([train, valid])
challenger = make_model().fit(fit_set[FEATURES], fit_set["target_wet_bulb_max_c"])
y_test = test["target_wet_bulb_max_c"].values
pred_test = challenger.predict(test[FEATURES])
test_metrics = scores(y_test, pred_test, "test")
persist = scores(y_test, test["wet_bulb_max_c"].values, "test")
test_metrics.update({k.replace("test", "test_persistence"): v for k, v in persist.items()})
test_metrics["test_skill_vs_persistence"] = 1 - test_metrics["test_mae"] / test_metrics["test_persistence_mae"]
season = test["obs_date"].dt.month.between(5, 9).values
test_metrics["test_mae_may_sep"] = float(mean_absolute_error(y_test[season], pred_test[season]))
test_metrics["test_persistence_mae_may_sep"] = float(mean_absolute_error(y_test[season], test["wet_bulb_max_c"].values[season]))
print(json.dumps({k: round(v, 3) for k, v in {**val_metrics, **test_metrics}.items()}, indent=1))

# permutation importance on a sample of test days (which features the model really relies on)
sample = test.sample(n=min(4000, len(test)), random_state=1)
imp = permutation_importance(challenger, sample[FEATURES], sample["target_wet_bulb_max_c"],
                             n_repeats=3, random_state=1, scoring="neg_mean_absolute_error")
importance = (pd.DataFrame({"feature": FEATURES, "mae_increase_c": imp.importances_mean})
              .sort_values("mae_increase_c", ascending=False).reset_index(drop=True))
print(importance.head(10))

# COMMAND ----------

# MAGIC %md ## 3 · Log, register, and promote only if better

# COMMAND ----------

client = MlflowClient()
with mlflow.start_run(run_name=f"challenger_{dt.datetime.utcnow():%Y%m%d_%H%M}") as run:
    mlflow.log_params({**PARAMS, "features": len(FEATURES), "train_end": TRAIN_END, "valid_end": VALID_END,
                       "train_rows": len(fit_set), "test_rows": len(test)})
    mlflow.log_metrics({**val_metrics, **test_metrics})
    mlflow.log_dict(importance.head(20).to_dict(orient="records"), "feature_importance.json")
    signature = infer_signature(test[FEATURES].head(50), challenger.predict(test[FEATURES].head(50)))
    info = mlflow.sklearn.log_model(challenger, artifact_path="model", signature=signature,
                                    input_example=test[FEATURES].head(5), registered_model_name=MODEL_NAME)
    run_id = run.info.run_id

# Unity Catalog search only filters by name, so pick this run's version in Python
new_version = getattr(info, "registered_model_version", None) or max(
    int(v.version) for v in client.search_model_versions(f"name = '{MODEL_NAME}'") if v.run_id == run_id)
new_version = str(new_version)

# champion / challenger: score the current champion on exactly the same test days
try:
    champ = client.get_model_version_by_alias(MODEL_NAME, "champion")
    champ_model = mlflow.sklearn.load_model(f"models:/{MODEL_NAME}@champion")
    champ_mae = float(mean_absolute_error(y_test, champ_model.predict(test[FEATURES])))
    champ_version = champ.version
except Exception:
    champ_mae, champ_version = float("inf"), None

promoted = test_metrics["test_mae"] < champ_mae - 0.005
if promoted:
    client.set_registered_model_alias(MODEL_NAME, "champion", new_version)
client.set_model_version_tag(MODEL_NAME, new_version, "test_mae", f"{test_metrics['test_mae']:.3f}")
client.set_model_version_tag(MODEL_NAME, new_version, "promoted", str(promoted))
print(f"challenger v{new_version}: test MAE {test_metrics['test_mae']:.3f} °C | champion v{champ_version}: "
      f"{champ_mae:.3f} °C | promoted: {promoted}")

# COMMAND ----------

# MAGIC %md ## 4 · Save the evaluation as tables (for the dashboard and the report)

# COMMAND ----------

row = {"evaluated_at": dt.datetime.now(dt.timezone.utc), "run_id": run_id, "model_version": int(new_version),
       "previous_champion_version": int(champ_version) if champ_version else None,
       "previous_champion_test_mae_c": None if champ_mae == float("inf") else champ_mae,
       "promoted_to_champion": bool(promoted), "train_rows": int(len(fit_set)), "test_rows": int(len(test)),
       "test_start": str(test["obs_date"].min().date()), "test_end": str(test["obs_date"].max().date()),
       **{k: float(v) for k, v in {**val_metrics, **test_metrics}.items()}}
spark.createDataFrame(pd.DataFrame([row])).write.mode("append").option("mergeSchema", "true") \
    .saveAsTable(f"{CATALOG}.ml.model_evaluations")

importance.assign(model_version=int(new_version), run_id=run_id).pipe(spark.createDataFrame) \
    .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.ml.feature_importance")

# back-test: every test day's prediction next to what really happened (for error-by-city charts)
backtest = test[["city_id", "obs_date", "target_date", "wet_bulb_max_c", "target_wet_bulb_max_c"]].copy()
backtest["predicted_wet_bulb_max_c"] = pred_test.round(2)
backtest["actual_level"] = level(backtest["target_wet_bulb_max_c"].values)
backtest["predicted_level"] = level(backtest["predicted_wet_bulb_max_c"].values)
backtest["model_version"] = int(new_version)
backtest = backtest.rename(columns={"obs_date": "based_on_date", "wet_bulb_max_c": "today_wet_bulb_max_c",
                                    "target_wet_bulb_max_c": "actual_wet_bulb_max_c"})
spark.createDataFrame(backtest).write.mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable(f"{CATALOG}.ml.backtest_predictions")

dbutils.notebook.exit(json.dumps({"model_version": int(new_version), "promoted": bool(promoted),
                                  "test_mae": round(test_metrics["test_mae"], 3),
                                  "persistence_mae": round(test_metrics["test_persistence_mae"], 3)}))
