"""Figures for the IEEE report, built from the numbers printed by notebooks/05_results_summary.py
and notebooks/04_optimise_and_cost.py (run of 5 Dec 2026)."""
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

OUT = Path(__file__).resolve().parents[1] / "report" / "figures"
OUT.mkdir(parents=True, exist_ok=True)
plt.rcParams.update({"font.family": "serif", "font.size": 8, "axes.spines.top": False, "axes.spines.right": False,
                     "axes.titlesize": 8.5, "axes.labelsize": 8, "legend.fontsize": 7, "figure.dpi": 200})
RED, ORANGE, GOLD, BLUE, GREY = "#c81e3a", "#ef6c2f", "#f2a93b", "#2b6cb0", "#8a93a3"

# 1. Heatwave days and dangerous wet-bulb hours per year
years = list(range(2015, 2027))
hw_days = [138, 251, 278, 286, 224, 182, 127, 301, 53, 371, 359, 193]
h28 = [7717, 9838, 10289, 8683, 10081, 13152, 9322, 7561, 9644, 15477, 9459, 7774]
fig, ax = plt.subplots(figsize=(3.45, 2.0))
bars = ax.bar(years, hw_days, color=[RED if y == 2024 else ORANGE for y in years], width=0.7, label="Heatwave days (all cities)")
ax.set_ylabel("Heatwave city-days")
ax.set_xticks(years, [str(y)[2:] if y != 2026 else "26*" for y in years], fontsize=6.5)
ax2 = ax.twinx(); ax2.spines["top"].set_visible(False)
ax2.plot(years, [h / 1000 for h in h28], color=BLUE, marker="o", ms=2.5, lw=1.2, label="Hours with Tw ≥ 28 °C (k)")
ax2.set_ylabel("Hours Tw ≥ 28 °C (k)", color=BLUE); ax2.tick_params(axis="y", colors=BLUE)
ax.set_xlabel("Year (*2026 to 30 Nov)")
h1, l1 = ax.get_legend_handles_labels(); h2, l2 = ax2.get_legend_handles_labels()
ax.legend(h1 + h2, l1 + l2, loc="upper left", frameon=False)
ax.set_ylim(0, 560); ax2.set_ylim(5, 19)
fig.tight_layout(); fig.savefig(OUT / "yearly.pdf"); plt.close(fig)

# 2. Per-city record wet-bulb and hours >= 28 C
cities = ["Sukkur", "Jacobabad", "Sibi", "Larkana", "D.I. Khan", "Peshawar", "Multan", "Nawabshah", "Bahawalpur",
          "Lahore", "Turbat", "Karachi", "Hyderabad", "Islamabad", "Gwadar", "Quetta"]
rec_tw = [34.1, 33.7, 33.0, 32.7, 32.2, 32.1, 32.0, 31.9, 31.7, 31.6, 31.0, 30.8, 30.6, 30.2, 29.6, 25.8]
h28c = [11439, 13408, 11646, 12852, 10856, 5781, 9594, 8032, 8015, 6709, 3648, 6142, 5015, 1016, 4844, 0]
fig, ax = plt.subplots(figsize=(3.45, 2.3))
ax.barh(cities[::-1], [h / 1000 for h in h28c[::-1]], color=ORANGE, height=0.7)
ax.set_xlabel("Hours with Tw ≥ 28 °C, 2015–2026 (thousands)")
for i, (c, tw) in enumerate(zip(cities[::-1], rec_tw[::-1])):
    ax.text(h28c[::-1][i] / 1000 + 0.2, i, f"max {tw:.1f} °C", va="center", fontsize=6.3,
            color=RED if tw >= 31 else GREY)
ax.set_xlim(0, 17.5)
fig.tight_layout(); fig.savefig(OUT / "cities.pdf"); plt.close(fig)

# 3. Karachi June 2015
days = list(range(15, 28))
tmax = [34.1, 35.4, 35.8, 39.2, 39.6, 42.3, 41.9, 40.6, 39.9, 34.7, 36.1, 35.7, 36.0]
twmax = [28.0, 28.8, 28.3, 28.4, 28.4, 29.1, 28.4, 29.4, 29.4, 29.3, 29.4, 29.2, 29.1]
hi = [42.2, 45.5, 44.9, 45.9, 47.3, 48.5, 49.0, 49.1, 48.0, 45.1, 47.7, 46.2, 45.4]
fig, ax = plt.subplots(figsize=(3.45, 2.35))
ax.axvspan(17.5, 23.5, color=RED, alpha=0.10, lw=0, label="Detected heatwave (18–23 Jun)")
ax.axhline(37.4, color=GREY, ls="--", lw=0.8, label="Karachi hot-day threshold 37.4 °C")
ax.plot(days, tmax, color=RED, marker="o", ms=2.5, lw=1.3, label="Daily Tmax")
ax.plot(days, hi, color=ORANGE, marker="s", ms=2.2, lw=1.0, label="Max heat index")
ax.plot(days, twmax, color=BLUE, marker="^", ms=2.5, lw=1.0, label="Max wet-bulb")
ax.set_xticks(days, [str(d) for d in days]); ax.set_xlabel("June 2015"); ax.set_ylabel("°C")
ax.set_ylim(25, 52)
ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.28), frameon=False, ncol=2, fontsize=6)
fig.tight_layout(); fig.savefig(OUT / "karachi2015.pdf"); plt.close(fig)

# 4. Storage
labels = ["Landing JSON", "Bronze (Delta)", "Silver (Delta)", "Gold daily (Delta)"]
mb = [93.5, 13.23, 25.66, 0.92]
fig, ax = plt.subplots(figsize=(3.45, 1.55))
ax.barh(labels[::-1], mb[::-1], color=[GOLD, RED, ORANGE, GREY][::-1], height=0.6)
for i, v in enumerate(mb[::-1]):
    ax.text(v + 1, i, f"{v:.1f} MB", va="center", fontsize=7)
ax.set_xlabel("Size (MB)"); ax.set_xlim(0, 110)
fig.tight_layout(); fig.savefig(OUT / "storage.pdf"); plt.close(fig)
print("figures written to", OUT)
