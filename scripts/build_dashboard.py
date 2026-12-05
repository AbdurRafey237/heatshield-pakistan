"""Generate dashboards/heatshield.lvdash.json (the AI/BI dashboard deployed by the bundle).

Keeping the dashboard as generated code makes it reviewable in Git: run
    python scripts/build_dashboard.py
and commit the JSON. The layout grid is 6 columns wide.
"""
import json
from pathlib import Path

CAT = "heatshield"
OUT = Path(__file__).resolve().parents[1] / "dashboards" / "heatshield.lvdash.json"

HEAT = ["#c81e3a", "#ef6c2f", "#f6b44a", "#2b7bb9", "#6a3d9a", "#33a02c", "#b15928", "#1f78b4",
        "#e31a1c", "#ff7f00", "#cab2d6", "#fb9a99", "#a6cee3", "#b2df8a", "#fdbf6f", "#999999"]

datasets = [
    {"name": "ds_daily", "displayName": "Daily status per city", "queryLines": [
        "SELECT s.city_id, c.city_name, c.region, s.obs_date, s.obs_year, s.obs_month, s.tmax_c, s.tmin_c,\n",
        "       s.rh_mean_pct, s.wet_bulb_max_c, s.heat_index_max_c, s.hours_wb_ge_28, s.hours_wb_ge_31,\n",
        "       s.is_hot_day, s.in_heatwave, s.heat_stress_level, s.heat_stress_rank, s.tmax_p95_c\n",
        f"FROM {CAT}.gold.city_daily_status s JOIN {CAT}.silver.dim_city c USING (city_id)"]},
    {"name": "ds_events", "displayName": "Heatwave events", "queryLines": [
        "SELECT e.*, c.region\n",
        f"FROM {CAT}.gold.heatwave_events e JOIN {CAT}.silver.dim_city c USING (city_id)\n",
        "ORDER BY e.heat_load_c_days DESC"]},
    {"name": "ds_yearly", "displayName": "Yearly summary", "queryLines": [
        f"SELECT * FROM {CAT}.gold.city_yearly_summary"]},
    {"name": "ds_latest", "displayName": "Latest status", "queryLines": [
        f"SELECT * FROM {CAT}.gold.city_latest_status"]},
    {"name": "ds_monthly", "displayName": "Monthly anomaly", "queryLines": [
        "SELECT m.*, c.city_name, c.region\n",
        f"FROM {CAT}.gold.city_monthly_anomaly m JOIN {CAT}.silver.dim_city c USING (city_id)"]},
]


def f(name, expr):
    return {"name": name, "expression": expr}


def q(dataset, fields, disaggregated=False, name="main_query"):
    return {"name": name, "query": {"datasetName": dataset, "fields": fields, "disaggregated": disaggregated}}


def place(widget, x, y, w, h):
    return {"widget": widget, "position": {"x": x, "y": y, "width": w, "height": h}}


def text(name, md):
    return {"name": name, "multilineTextboxSpec": {"lines": md.splitlines(keepends=True)}}


def counter(name, title, dataset, expr, label):
    return {"name": name, "queries": [q(dataset, [f(label, expr)])],
            "spec": {"version": 2, "widgetType": "counter",
                     "encodings": {"value": {"fieldName": label, "displayName": title}},
                     "frame": {"showTitle": True, "title": title}}}


def chart(name, title, kind, dataset, x, y, color=None, xscale="temporal", desc=None, colors=None):
    fields = [f(x[0], x[1]), f(y[0], y[1])] + ([f(color[0], color[1])] if color else [])
    enc = {"x": {"fieldName": x[0], "displayName": x[2], "scale": {"type": xscale}},
           "y": {"fieldName": y[0], "displayName": y[2], "scale": {"type": "quantitative"}}}
    if color:
        enc["color"] = {"fieldName": color[0], "displayName": color[2], "scale": {"type": "categorical"}}
    frame = {"showTitle": True, "title": title}
    if desc:
        frame.update({"showDescription": True, "description": desc})
    spec = {"version": 3, "widgetType": kind, "encodings": enc, "frame": frame}
    spec["mark"] = {"colors": colors or HEAT}
    return {"name": name, "queries": [q(dataset, fields)], "spec": spec}


def heatmap(name, title, dataset, x, y, color, desc=None):
    fields = [f(x[0], x[1]), f(y[0], y[1]), f(color[0], color[1])]
    frame = {"showTitle": True, "title": title}
    if desc:
        frame.update({"showDescription": True, "description": desc})
    return {"name": name, "queries": [q(dataset, fields)],
            "spec": {"version": 3, "widgetType": "heatmap",
                     "encodings": {
                         "x": {"fieldName": x[0], "displayName": x[2], "scale": {"type": "categorical"}},
                         "y": {"fieldName": y[0], "displayName": y[2], "scale": {"type": "categorical"}},
                         "color": {"fieldName": color[0], "displayName": color[2],
                                   "scale": {"type": "quantitative",
                                             "colorRamp": {"mode": "scheme", "scheme": "reds"}}}},
                     "frame": frame}}


def table(name, title, dataset, cols):
    fields = [f(c, f"`{c}`") for c, _ in cols]
    columns = []
    for i, (c, label) in enumerate(cols):
        columns.append({
            "fieldName": c, "displayName": label, "title": label, "type": "string", "displayAs": "string",
            "visible": True, "order": i, "alignContent": "left", "allowSearch": False, "allowHTML": False,
            "highlightLinks": False, "useMonospaceFont": False, "preserveWhitespace": False,
            "booleanValues": ["false", "true"], "imageUrlTemplate": "{{ @ }}", "imageTitleTemplate": "{{ @ }}",
            "imageWidth": "", "imageHeight": "", "linkUrlTemplate": "{{ @ }}", "linkTextTemplate": "{{ @ }}",
            "linkTitleTemplate": "{{ @ }}", "linkOpenInNewTab": True})
    return {"name": name, "queries": [q(dataset, fields, disaggregated=True)],
            "spec": {"version": 1, "widgetType": "table", "encodings": {"columns": columns},
                     "invisibleColumns": [], "allowHTMLByDefault": False, "itemsPerPage": 12,
                     "paginationSize": "default", "condensed": True, "withRowNumber": False,
                     "frame": {"showTitle": True, "title": title}}}


def filt(name, title, kind, field, datasets_):
    queries, enc = [], []
    for ds in datasets_:
        qn = f"f_{name}_{ds}"
        queries.append(q(ds, [f(field, f"`{field}`"),
                              f(f"{field}_associativity", "COUNT_IF(`associative_filter_predicate_group`)")],
                         name=qn))
        enc.append({"fieldName": field, "displayName": title, "queryName": qn})
    return {"name": name, "queries": queries,
            "spec": {"version": 2, "widgetType": kind, "encodings": {"fields": enc},
                     "frame": {"showTitle": True, "title": title}}}


overview = [
    place(text("title", "# HeatShield Pakistan\n"
               "Daily **heat stress** in 16 Pakistani cities, measured as **wet-bulb temperature (Tw)** — heat and "
               "humidity combined. Tw ≥ 28 °C is *Danger*, Tw ≥ 31 °C is *Extreme* (near the measured limit for healthy "
               "adults). Source: ERA5 reanalysis via Open-Meteo (CC BY 4.0), refreshed daily at 07:30 PKT."), 0, 0, 6, 2),
    place(filt("f_city", "City", "filter-multi-select", "city_name",
               ["ds_daily", "ds_events", "ds_yearly", "ds_latest", "ds_monthly"]), 0, 2, 2, 1),
    place(filt("f_region", "Region", "filter-multi-select", "region",
               ["ds_daily", "ds_events", "ds_yearly", "ds_latest", "ds_monthly"]), 2, 2, 2, 1),
    place(filt("f_date", "Date range", "filter-date-range-picker", "obs_date", ["ds_daily"]), 4, 2, 2, 1),
    place(counter("c_events", "Heatwave events detected", "ds_events", "COUNT(`heatwave_event_id`)", "events"), 0, 3, 2, 2),
    place(counter("c_peak_wb", "Highest wet-bulb (°C)", "ds_daily", "MAX(`wet_bulb_max_c`)", "peak_wb"), 2, 3, 2, 2),
    place(counter("c_danger", "City-days at Danger or worse", "ds_daily", "COUNT_IF(`heat_stress_rank` >= 2)", "danger_days"), 4, 3, 2, 2),
    place(chart("l_wb", "Monthly peak wet-bulb temperature by city", "line", "ds_daily",
                ("month", 'DATE_TRUNC("MONTH", `obs_date`)', "Month"), ("wb", "MAX(`wet_bulb_max_c`)", "Peak wet-bulb (°C)"),
                color=("city_name", "`city_name`", "City"),
                desc="Hover to compare cities; narrow the date range for daily detail. 28 °C = Danger, 31 °C = Extreme."), 0, 5, 6, 7),
    place(chart("b_hw_days", "Heatwave days per year", "bar", "ds_yearly",
                ("obs_year", "`obs_year`", "Year"), ("hw", "SUM(`heatwave_days`)", "Heatwave days"),
                color=("region", "`region`", "Region"), xscale="categorical",
                desc="A heatwave = 3+ consecutive days above the city's own 95th-percentile Tmax."), 0, 12, 3, 7),
    place(chart("b_danger_hours", "Hours at Danger wet-bulb (≥ 28 °C) by city", "bar", "ds_yearly",
                ("city_name", "`city_name`", "City"), ("h", "SUM(`hours_wb_ge_28`)", "Hours with Tw ≥ 28 °C"),
                xscale="categorical"), 3, 12, 3, 7),
    place(heatmap("hm_calendar", "Heat calendar: monthly peak wet-bulb (°C)", "ds_monthly",
                  ("obs_month", "`obs_month`", "Month"), ("obs_year", "`obs_year`", "Year"),
                  ("wb", "MAX(`max_wet_bulb_c`)", "Peak wet-bulb (°C)"),
                  desc="Pick one city in the filter above for its own calendar."), 0, 19, 3, 8),
    place(chart("l_anom", "Monthly Tmax anomaly vs 2015–2024 normal", "bar", "ds_monthly",
                ("month_start", "`month_start`", "Month"), ("a", "AVG(`tmax_anomaly_c`)", "Anomaly (°C)"),
                desc="Average across selected cities. Positive = hotter than that month's normal."), 3, 19, 3, 8),
    place(table("t_events", "Most severe heatwaves (sorted by heat load)", "ds_events",
                [("city_name", "City"), ("start_date", "Start"), ("end_date", "End"), ("duration_days", "Days"),
                 ("peak_tmax_c", "Peak Tmax °C"), ("peak_wet_bulb_c", "Peak Tw °C"),
                 ("heat_load_c_days", "Heat load °C·days"), ("severity", "Severity")]), 0, 27, 6, 8),
]

latest = [
    place(text("latest_title", "## Latest complete day\n"
               "Each city's most recent full day of data (ERA5 arrives ~5 days late) and the worst value of the last 7 days."), 0, 0, 6, 2),
    place(table("t_latest", "City status", "ds_latest",
                [("city_name", "City"), ("region", "Region"), ("latest_date", "Date"), ("tmax_c", "Tmax °C"),
                 ("wet_bulb_max_c", "Max Tw °C"), ("heat_stress_level", "Stress level"),
                 ("wet_bulb_max_7d_c", "7-day max Tw °C"), ("in_heatwave", "In heatwave?"),
                 ("population", "Population")]), 0, 2, 6, 9),
    place(chart("b_exposure", "Population exposure: person-hours with Tw ≥ 28 °C", "bar", "ds_yearly",
                ("obs_year", "`obs_year`", "Year"), ("p", "SUM(`person_hours_wb_ge_28`)", "Person-hours"),
                color=("city_name", "`city_name`", "City"), xscale="categorical",
                desc="Hours of dangerous humid heat × city population (GeoNames)."), 0, 11, 6, 7),
]

dashboard = {"datasets": datasets,
             "pages": [{"name": "overview", "displayName": "Heat stress monitor", "layout": overview},
                       {"name": "latest", "displayName": "Latest & exposure", "layout": latest}]}
OUT.parent.mkdir(exist_ok=True)
OUT.write_text(json.dumps(dashboard, indent=2))
print("wrote", OUT)
