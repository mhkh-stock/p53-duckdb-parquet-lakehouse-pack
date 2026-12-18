"""Charts from the gold mart CSVs + summary JSON (SAMPLE data)."""
import json

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

from pipeline import OUT

plt.rcParams.update({"figure.dpi": 150, "font.size": 9})
TEAL, AMBER, GREY = "#0f766e", "#d97706", "#64748b"


def _save(fig, name):
    fig.tight_layout()
    fig.savefig(OUT / name)
    plt.close(fig)


def build_charts():
    monthly = pd.read_csv(OUT / "mart_monthly_SAMPLE.csv")
    cat = pd.read_csv(OUT / "mart_category_month_SAMPLE.csv")
    region = pd.read_csv(OUT / "mart_region_month_SAMPLE.csv")
    summary = json.loads((OUT / "lakehouse_summary.json").read_text())
    bench = summary["benchmark"]

    fig, ax = plt.subplots(figsize=(7, 3.6))
    ax.bar(monthly["order_month"], monthly["revenue_pkr"] / 1e6,
           color=TEAL, label="Revenue")
    ax.plot(monthly["order_month"], monthly["margin_pkr"] / 1e6,
            color=AMBER, marker="o", linewidth=2, label="Margin")
    ax.set_ylabel("PKR millions")
    ax.set_title("Monthly revenue and margin (SAMPLE)\n"
                 "Jan-Mar revenue is gross: discount column did not exist yet")
    ax.legend()
    _save(fig, "monthly_revenue.png")

    pivot = (cat.pivot(index="order_month", columns="category",
                       values="revenue_pkr").fillna(0) / 1e6)
    fig, ax = plt.subplots(figsize=(7, 3.6))
    pivot.plot(kind="bar", stacked=True, ax=ax,
               color=["#0f766e", "#d97706", "#2563eb", "#9333ea", "#64748b"])
    ax.set_ylabel("PKR millions")
    ax.set_xlabel("")
    ax.set_title("Revenue by category and month (SAMPLE)")
    ax.legend(fontsize=7, ncol=2)
    plt.setp(ax.get_xticklabels(), rotation=0)
    _save(fig, "category_revenue.png")

    reg = (region.groupby("region")["revenue_pkr"].sum()
           .sort_values() / 1e6)
    fig, ax = plt.subplots(figsize=(7, 3.2))
    ax.barh(reg.index, reg.values, color=TEAL)
    ax.set_xlabel("Revenue, Jan-Jun 2026 (PKR millions, SAMPLE)")
    ax.set_title("Revenue by region")
    _save(fig, "region_revenue.png")

    fig, axes = plt.subplots(1, 2, figsize=(7, 3.4))
    labels = ["DuckDB\nParquet", "pandas\nCSV", "SQLite\n(table)"]
    times = [bench["duckdb_parquet_ms"], bench["pandas_csv_ms"],
             bench["sqlite_ms"]]
    axes[0].bar(labels, times, color=[TEAL, AMBER, GREY])
    axes[0].set_ylabel("Median ms (15 runs)")
    axes[0].set_title("Same aggregation, 3 engines")
    sizes = [bench["raw_order_files_bytes"] / 1024,
             bench["bronze_orders_parquet_bytes"] / 1024,
             bench["silver_flat_csv_bytes"] / 1024,
             bench["silver_orders_parquet_bytes"] / 1024]
    axes[1].bar(["Raw\nfiles", "Bronze\nParquet", "Silver\nflat CSV",
                 "Silver\nParquet"], sizes,
                color=[GREY, TEAL, AMBER, TEAL])
    axes[1].set_ylabel("KB on disk")
    axes[1].set_title("Storage: CSV/JSON vs Parquet")
    fig.suptitle("Benchmark on this machine, small SAMPLE (indicative)")
    _save(fig, "benchmark.png")
    print("charts: monthly_revenue, category_revenue, region_revenue, benchmark")


if __name__ == "__main__":
    build_charts()
