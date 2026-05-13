"""
03_visualisation.py
Extracts results from MongoDB Atlas and generates
six publication-quality figures saved to charts/.

Usage:
    python 03_visualisation.py
"""

import os
import warnings
import pandas as pd
import numpy as np
import matplotlib
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import matplotlib.dates as mdates
import seaborn as sns
from pymongo import MongoClient

import config

matplotlib.use("Agg")
warnings.filterwarnings("ignore")
os.makedirs(config.CHARTS_DIR, exist_ok=True)

sns.set_theme(style="whitegrid", palette="muted", font_scale=1.1)

DPI    = 150
WIDE   = (12, 5)
STD    = (10, 6)
MAIN   = ["Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island"]
COLORS = {
    "Manhattan":    "#2196F3",
    "Brooklyn":     "#4CAF50",
    "Queens":       "#FF9800",
    "Bronx":        "#9C27B0",
    "Staten Island":"#F44336",
}

print("=" * 60)
print("  Urban Pulse — Step 3: Visualisation")
print("=" * 60)

client = MongoClient(config.MONGO_URI, serverSelectionTimeoutMS=10000)
db     = client[config.MONGO_DB]

def load(collection):
    df = pd.DataFrame(list(db[collection].find({}, {"_id": 0})))
    print(f"  Loaded '{collection}': {len(df):,} rows")
    return df

def save_fig(fig, name):
    path = os.path.join(config.CHARTS_DIR, name)
    fig.savefig(path, dpi=DPI, bbox_inches="tight")
    plt.close(fig)
    print(f"  Saved: {path}")

df_q1 = load(config.MONGO_COLLECTIONS["q1"])
df_q2 = load(config.MONGO_COLLECTIONS["q2"])
df_q3 = load(config.MONGO_COLLECTIONS["q3"])
print()


# ── Figure 1: Trip count by borough, weekday vs weekend ──────
q1 = (
    df_q1[df_q1["borough"].isin(MAIN)]
    .groupby(["borough", "day_type"], as_index=False)
    .agg(total_trips=("trip_count", "sum"))
)
pivot = q1.pivot(index="borough", columns="day_type", values="total_trips").loc[MAIN]

fig, ax = plt.subplots(figsize=WIDE)
pivot.plot(kind="bar", ax=ax, color=["#2196F3", "#FF7043"], edgecolor="white", width=0.7)
ax.set_title("Figure 1: Total Taxi Trip Count by Borough — Weekday vs Weekend\n(NYC, Jan–Mar 2024)", fontweight="bold")
ax.set_xlabel("Borough")
ax.set_ylabel("Total Trips")
ax.set_xticklabels(ax.get_xticklabels(), rotation=0)
ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"{x:,.0f}"))
ax.legend(title="Day Type")
ax.grid(axis="y", alpha=0.4)
plt.tight_layout()
save_fig(fig, "fig1_q1_trip_count.png")


# ── Figure 2: Average fare by borough, weekday vs weekend ────
q1_fare = (
    df_q1[df_q1["borough"].isin(MAIN)]
    .groupby(["borough", "day_type"], as_index=False)
    .agg(avg_fare=("avg_fare", "mean"))
)
pivot_fare = q1_fare.pivot(index="borough", columns="day_type", values="avg_fare").loc[MAIN]

fig, ax = plt.subplots(figsize=WIDE)
pivot_fare.plot(kind="bar", ax=ax, color=["#4CAF50", "#FF9800"], edgecolor="white", width=0.7)
ax.set_title("Figure 2: Average Taxi Fare by Borough — Weekday vs Weekend\n(NYC, Jan–Mar 2024)", fontweight="bold")
ax.set_xlabel("Borough")
ax.set_ylabel("Average Fare (USD)")
ax.set_xticklabels(ax.get_xticklabels(), rotation=0)
ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"${x:,.2f}"))
ax.legend(title="Day Type")
ax.grid(axis="y", alpha=0.4)
plt.tight_layout()
save_fig(fig, "fig2_q1_avg_fare.png")


# ── Figure 3: 311 complaints vs taxi trips (Manhattan) ───────
df_q2["date"] = pd.to_datetime(df_q2["date"])
manhattan = df_q2[df_q2["borough"] == "Manhattan"].sort_values("date")

fig, ax1 = plt.subplots(figsize=WIDE)
ax2 = ax1.twinx()
ax1.plot(manhattan["date"], manhattan["complaint_count"], color="#E53935", linewidth=1.5, label="311 Complaints")
ax1.fill_between(manhattan["date"], manhattan["complaint_count"], alpha=0.1, color="#E53935")
ax2.plot(manhattan["date"], manhattan["trip_count"], color="#1E88E5", linewidth=1.5, label="Taxi Trips")
for _, row in manhattan[manhattan["surge_flag"] == 1].iterrows():
    ax1.axvline(x=row["date"], color="#FF6F00", alpha=0.25, linewidth=1)
ax1.set_title("Figure 3: Daily 311 Complaints vs Taxi Trip Frequency\n(Manhattan, Jan–Mar 2024 | Orange = surge days)", fontweight="bold")
ax1.set_xlabel("Date")
ax1.set_ylabel("311 Complaint Count", color="#E53935")
ax2.set_ylabel("Taxi Trip Count", color="#1E88E5")
ax1.xaxis.set_major_formatter(mdates.DateFormatter("%b %d"))
ax1.xaxis.set_major_locator(mdates.WeekdayLocator(interval=2))
plt.xticks(rotation=30)
lines = ax1.get_legend_handles_labels()[0] + ax2.get_legend_handles_labels()[0]
labels = ax1.get_legend_handles_labels()[1] + ax2.get_legend_handles_labels()[1]
ax1.legend(lines, labels, loc="upper right")
plt.tight_layout()
save_fig(fig, "fig3_q2_complaint_vs_trips.png")


# ── Figure 4: Pearson correlation per borough ─────────────────
corr_rows = []
for borough in MAIN:
    b = df_q2[df_q2["borough"] == borough]
    if len(b) > 1:
        r = round(b["complaint_count"].corr(b["trip_count"]), 3)
        corr_rows.append({"borough": borough, "r": r})
corr_df = pd.DataFrame(corr_rows)

fig, ax = plt.subplots(figsize=(8, 4))
colors = ["#2196F3" if v < 0 else "#E53935" for v in corr_df["r"]]
bars = ax.barh(corr_df["borough"], corr_df["r"], color=colors, edgecolor="white")
ax.axvline(0, color="black", linewidth=0.8)
ax.set_title("Figure 4: Pearson Correlation — Daily 311 Complaints vs Taxi Trips\n(Per Borough, Jan–Mar 2024)", fontweight="bold")
ax.set_xlabel("Pearson r  (negative = more complaints → fewer trips)")
ax.set_xlim(-1, 1)
for bar, val in zip(bars, corr_df["r"]):
    x = bar.get_width() + 0.02 if val >= 0 else bar.get_width() - 0.02
    ax.text(x, bar.get_y() + bar.get_height() / 2, str(val), va="center",
            ha="left" if val >= 0 else "right", fontsize=9)
plt.tight_layout()
save_fig(fig, "fig4_q2_correlation.png")


# ── Figure 5: Average fare by weather severity and borough ────
df_q3_main = df_q3[df_q3["borough"].isin(MAIN)].copy()
sev_order  = ["Clear", "Cloudy", "Rain", "Snow", "Severe"]
weather_agg = (
    df_q3_main.groupby(["borough", "weather_severity"], as_index=False)["avg_fare"]
    .mean().round(2)
)
weather_agg["weather_severity"] = pd.Categorical(weather_agg["weather_severity"], sev_order, ordered=True)
weather_agg = weather_agg.sort_values("weather_severity")

fig, ax = plt.subplots(figsize=WIDE)
sns.barplot(data=weather_agg, x="weather_severity", y="avg_fare", hue="borough",
            palette=COLORS, ax=ax, edgecolor="white")
ax.set_title("Figure 5: Average Taxi Fare by Weather Severity and Borough\n(NYC, Jan–Mar 2024)", fontweight="bold")
ax.set_xlabel("Weather Severity")
ax.set_ylabel("Average Fare (USD)")
ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"${x:,.2f}"))
ax.legend(title="Borough", bbox_to_anchor=(1.01, 1), loc="upper left")
ax.grid(axis="y", alpha=0.4)
plt.tight_layout()
save_fig(fig, "fig5_q3_fare_by_weather.png")


# ── Figure 6: Fare surge rate vs precipitation (Manhattan) ───
man = df_q3_main[df_q3_main["borough"] == "Manhattan"].copy()
man["precipitation_mm"] = pd.to_numeric(man["precipitation_mm"], errors="coerce")
man["surge_flag"]       = pd.to_numeric(man["surge_flag"],       errors="coerce")
man["precip_bin"] = (man["precipitation_mm"] // 0.5) * 0.5

surge_rain = (
    man.groupby("precip_bin", as_index=False)
    .agg(surge_rate=("surge_flag", "mean"), obs=("surge_flag", "count"))
)
surge_rain = surge_rain[surge_rain["obs"] >= 10]

fig, ax = plt.subplots(figsize=STD)
ax.scatter(surge_rain["precip_bin"], surge_rain["surge_rate"] * 100,
           s=surge_rain["obs"] / 2, alpha=0.6, color="#1E88E5", edgecolors="navy", linewidths=0.5)
if len(surge_rain) > 2:
    z = np.polyfit(surge_rain["precip_bin"], surge_rain["surge_rate"] * 100, 1)
    x_range = [surge_rain["precip_bin"].min(), surge_rain["precip_bin"].max()]
    ax.plot(x_range, np.poly1d(z)(x_range), "r--", linewidth=1.5, alpha=0.7, label="Trend")
    ax.legend()
ax.set_title("Figure 6: Taxi Fare Surge Rate vs Precipitation Intensity\n(Manhattan, Jan–Mar 2024 | Bubble size = observation count)", fontweight="bold")
ax.set_xlabel("Precipitation (mm/hour)")
ax.set_ylabel("Fare Surge Rate (%)")
ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"{x:.0f}%"))
ax.grid(alpha=0.4)
plt.tight_layout()
save_fig(fig, "fig6_q3_surge_vs_rain.png")

client.close()

print("\n" + "=" * 60)
print("  Visualisation complete.")
print(f"  Charts saved to: {config.CHARTS_DIR}")
print("=" * 60)
