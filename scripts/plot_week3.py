"""Read actual Athena CSV exports and create charts (no AWS/credentials required)."""
import argparse
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as ticker
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
PERIOD = "NYC Yellow Taxi | 2019-01 to 2020-06"
BLUE = "#2563a6"

def read_csv(folder, name, numeric):
    path = folder / f"{name}.csv"
    if not path.is_file():
        raise FileNotFoundError(f"Missing Athena result: {path}")
    df = pd.read_csv(path)
    df.columns = df.columns.str.strip().str.lower()
    if df.empty:
        raise ValueError(f"{path} contains no result rows.")
    for col in numeric:
        df[col] = pd.to_numeric(df[col], errors="raise")
        if df[col].isna().any():
            raise ValueError(f"Null value in {name}.{col}")
    return df

def save(fig, ax, folder, name, title, ylabel=None):
    ax.set_title(title, pad=12, fontsize=13, fontweight="bold")
    if ylabel:
        ax.set_ylabel(ylabel)
    fig.text(0.01, 0.01, PERIOD + " | Source: Amazon Athena (Spark Parquet)", fontsize=8)
    fig.tight_layout(rect=(0, 0.035, 1, 1))
    path = folder / f"{name}.png"
    fig.savefig(path, dpi=180, bbox_inches="tight")
    plt.close(fig)
    print("SAVED", path)

def axis():
    fig, ax = plt.subplots(figsize=(10, 5.3))
    ax.grid(axis="y", alpha=.2)
    ax.set_axisbelow(True)
    return fig, ax

def format_count(ax):
    ax.yaxis.set_major_formatter(ticker.StrMethodFormatter("{x:,.0f}"))

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", type=Path, default=ROOT / "results/week3")
    ap.add_argument("--output", type=Path, default=ROOT / "charts/week3")
    args = ap.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    result, out = args.results, args.output

    q = read_csv(result, "Q01", ["pickup_hour", "trip_count"]).sort_values("pickup_hour")
    fig, ax = axis()
    ax.bar(q.pickup_hour, q.trip_count, color=BLUE)
    ax.set(xlabel="Pickup hour (New York local time)", xticks=range(24))
    format_count(ax)
    save(fig, ax, out, "Q01_peak_hours", "Taxi trips by pickup hour", "Trips")

    q = read_csv(result, "Q02", ["day_of_week", "avg_trips_per_day"])
    q["order"] = q.day_of_week.replace({1: 8})
    q = q.sort_values("order")
    fig, ax = axis()
    ax.bar(q.day_name, q.avg_trips_per_day, color=BLUE)
    format_count(ax)
    save(fig, ax, out, "Q02_weekdays", "Average daily trips by day of week", "Trips / observed day")

    q = read_csv(result, "Q03", ["pickup_hour", "avg_trips_per_day"])
    q["weekend"] = q.is_weekend.astype(str).str.lower().map({"false": "Weekday", "true": "Weekend"})
    if q.weekend.isna().any() or q.weekend.nunique() != 2:
        raise ValueError("Q03 must contain both weekday and weekend.")
    fig, ax = axis()
    for name, group in q.groupby("weekend"):
        group = group.sort_values("pickup_hour")
        ax.plot(group.pickup_hour, group.avg_trips_per_day, marker="o", ms=3, label=name)
    ax.set(xlabel="Pickup hour (New York local time)", xticks=range(24))
    ax.legend()
    format_count(ax)
    save(fig, ax, out, "Q03_weekday_vs_weekend", "Hourly demand: weekday vs weekend", "Trips / observed day")

    q = read_csv(result, "Q04", ["year", "month", "trip_count"]).sort_values(["year", "month"])
    x = q.year.astype(int).astype(str) + "-" + q.month.astype(int).astype(str).str.zfill(2)
    fig, ax = axis()
    ax.plot(x, q.trip_count, color=BLUE, marker="o")
    ax.tick_params(axis="x", rotation=45)
    format_count(ax)
    save(fig, ax, out, "Q04_monthly_trend", "Monthly taxi trips", "Trips")

    for name, prefix, direction in [("Q05", "pu", "pickup"), ("Q06", "do", "dropoff")]:
        q = read_csv(result, name, ["trip_count"]).sort_values("trip_count", ascending=True)
        labels = q[f"{prefix}_borough"].astype(str) + " / " + q[f"{prefix}_zone"].astype(str)
        fig, ax = plt.subplots(figsize=(11, 6.2))
        ax.barh(labels, q.trip_count, color=BLUE)
        ax.set_xlabel("Trips")
        ax.xaxis.set_major_formatter(ticker.StrMethodFormatter("{x:,.0f}"))
        save(fig, ax, out, f"{name}_top_{direction}_zones", f"Top 10 {direction} zones")

    q = read_csv(result, "Q08", ["pulocationid", "zone_total", "pickup_hour", "trip_count"])
    q["zone_label"] = q.pu_borough.astype(str) + " / " + q.pu_zone.astype(str) + " (" + q.pulocationid.astype(int).astype(str) + ")"
    ordering = q.sort_values(["zone_total", "pulocationid"], ascending=[False, True]).zone_label.drop_duplicates()
    matrix = q.pivot(index="zone_label", columns="pickup_hour", values="trip_count").reindex(index=ordering, columns=range(24))
    if matrix.isna().any().any():
        raise ValueError("Q08 has missing zone/hour combinations; run the provided Q08.sql.")
    fig, ax = plt.subplots(figsize=(12, 6))
    img = ax.imshow(matrix.to_numpy(), aspect="auto", cmap="YlOrRd")
    ax.set_xticks(range(24))
    ax.set_yticks(range(len(matrix)), labels=matrix.index)
    ax.set_xlabel("Pickup hour (New York local time)")
    cbar = fig.colorbar(img, ax=ax)
    cbar.set_label("Trips")
    save(fig, ax, out, "Q08_hotspots_heatmap", "Pickup demand heatmap (top 10 zones)")

    q = read_csv(result, "Q09", ["pickup_hour", "avg_duration_minutes"]).sort_values("pickup_hour")
    fig, ax = axis()
    ax.plot(q.pickup_hour, q.avg_duration_minutes, color=BLUE, marker="o", ms=4)
    ax.set(xlabel="Pickup hour (New York local time)", xticks=range(24))
    save(fig, ax, out, "Q09_avg_duration", "Average trip duration by pickup hour", "Minutes")

if __name__ == "__main__":
    main()
