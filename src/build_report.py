"""PDF report from the summary JSON + mart CSVs (SAMPLE data)."""
import json

import pandas as pd
from reportlab.lib.pagesizes import A4
from reportlab.lib.units import mm
from reportlab.platypus import (Image, Paragraph, SimpleDocTemplate,
                                Spacer, Table, TableStyle)
from reportlab.lib import colors
from reportlab.lib.styles import getSampleStyleSheet

from pipeline import OUT

TEAL = colors.HexColor("#0F766E")


def _table(data, widths):
    t = Table(data, colWidths=widths, repeatRows=1)
    t.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), TEAL),
        ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
        ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
        ("FONTSIZE", (0, 0), (-1, -1), 8.5),
        ("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#CBD5E1")),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1),
         [colors.white, colors.HexColor("#F0FDF9")]),
        ("ALIGN", (1, 0), (-1, -1), "RIGHT"),
    ]))
    return t


def build_report():
    s = json.loads((OUT / "lakehouse_summary.json").read_text())
    monthly = pd.read_csv(OUT / "mart_monthly_SAMPLE.csv")
    region = pd.read_csv(OUT / "mart_region_month_SAMPLE.csv")
    bench = s["benchmark"]
    styles = getSampleStyleSheet()
    h1, h2, body = styles["Title"], styles["Heading2"], styles["BodyText"]
    story = [
        Paragraph("DuckDB + Parquet Analytics Lakehouse", h1),
        Paragraph("Bahawalpur Home &amp; Kitchen Wholesale (fictional) — "
                  "SAMPLE delivery on synthetic data, seed 53. "
                  "Fast analytics without a warehouse bill: monthly CSV "
                  "drops and a JSON API drop become a partitioned Parquet "
                  "lake, cleaned in silver, modelled as a DuckDB star "
                  "schema with dashboard marts.", body),
        Spacer(1, 4 * mm),
        Paragraph("What the pipeline did", h2),
        Paragraph(
            f"{s['bronze_rows']:,} raw order lines landed in bronze "
            f"Parquet exactly as received. Silver quarantined "
            f"{s['quarantined_rows']} defective rows with reasons, removed "
            f"{s['exact_duplicates_removed']} exact duplicates (including "
            f"the API re-drop) and {s['conflicting_duplicates_removed']} "
            f"conflicting duplicates (latest ingest wins), repaired "
            f"{s['qty_type_drift_repaired']} text quantities and "
            f"{s['price_type_drift_repaired']} text prices, and kept "
            f"{s['silver_rows']:,} clean lines worth "
            f"PKR {s['silver_revenue_pkr']:,.0f}. "
            f"{s['late_arriving_rows']} kept lines arrived in a later "
            f"month's file than their order month and were partitioned "
            f"by order month, so history stays correct.", body),
        Spacer(1, 3 * mm),
        Paragraph("Monthly mart (gold)", h2),
    ]
    data = [["Month", "Orders", "Lines", "Customers", "Revenue PKR",
             "Margin PKR", "AOV PKR"]]
    for r in monthly.itertuples():
        data.append([r.order_month, f"{r.orders:,}", f"{r.order_lines:,}",
                     f"{r.active_customers:,}", f"{r.revenue_pkr:,.0f}",
                     f"{r.margin_pkr:,.0f}", f"{r.avg_order_value_pkr:,.0f}"])
    story.append(_table(data, [22 * mm, 18 * mm, 18 * mm, 24 * mm,
                               30 * mm, 30 * mm, 24 * mm]))
    story += [
        Spacer(1, 2 * mm),
        Paragraph("Jan–Mar revenue is gross: the discount_pct column only "
                  "appears in the April drop (schema evolution, handled "
                  "with union_by_name). Apr–Jun revenue is net of "
                  "discount. The mart flags this per month instead of "
                  "hiding it.", body),
        Spacer(1, 3 * mm),
        Image(str(OUT / "monthly_revenue.png"), width=160 * mm,
              height=82 * mm),
        Spacer(1, 3 * mm),
        Paragraph("Regions", h2),
    ]
    reg = (region.groupby("region")[["orders", "revenue_pkr", "margin_pkr"]]
           .sum().sort_values("revenue_pkr", ascending=False))
    data = [["Region", "Orders", "Revenue PKR", "Margin PKR"]]
    for name, r in reg.iterrows():
        data.append([name, f"{int(r.orders):,}", f"{r.revenue_pkr:,.0f}",
                     f"{r.margin_pkr:,.0f}"])
    story.append(_table(data, [55 * mm, 30 * mm, 40 * mm, 40 * mm]))
    story += [
        Spacer(1, 3 * mm),
        Image(str(OUT / "benchmark.png"), width=160 * mm, height=78 * mm),
        Spacer(1, 3 * mm),
        Paragraph("Benchmark (honest, small SAMPLE)", h2),
        Paragraph(
            f"Same aggregation (revenue by month x category) over the "
            f"identical cleaned rows, median of {bench['reps']} runs on "
            f"this machine: DuckDB on partitioned Parquet "
            f"{bench['duckdb_parquet_ms']} ms, pandas on flat CSV "
            f"{bench['pandas_csv_ms']} ms, SQLite table "
            f"{bench['sqlite_ms']} ms (plus a one-time "
            f"{bench['sqlite_load_ms_once']} ms load). A one-month query "
            f"scans {s['pruning']['one_month']['files_scanned']} of "
            f"{s['pruning']['one_month']['files_total']} silver files "
            f"(partition pruning, proven with EXPLAIN ANALYZE) and takes "
            f"{bench['one_month_duckdb_parquet_ms']} ms vs "
            f"{bench['one_month_pandas_csv_ms']} ms for pandas reading "
            f"the whole CSV. Storage: raw files "
            f"{bench['raw_order_files_bytes']:,} bytes become "
            f"{bench['bronze_orders_parquet_bytes']:,} bytes of bronze Parquet "
            f"({bench['raw_to_bronze_ratio']}x smaller); silver is "
            f"{bench['silver_orders_parquet_bytes']:,} bytes vs "
            f"{bench['silver_flat_csv_bytes']:,} as flat CSV "
            f"({bench['silver_csv_to_parquet_ratio']}x). At this small "
            f"scale timings are indicative; the storage and pruning "
            f"effects are the ones that grow with data.", body),
        Spacer(1, 3 * mm),
        Paragraph("Honest limits", h2),
        Paragraph(
            "DuckDB + plain Parquet is not Delta Lake or Iceberg: there "
            "is no ACID transaction log and no built-in time travel. "
            "This pack's snapshot is a manifest (file list, sizes, "
            "hashes, row counts) plus folder copies — enough to audit "
            "and restore manually, not a table format. Concurrent "
            "writers are not supported; one pipeline run at a time. "
            "The business and data are synthetic with defects planted "
            "on purpose so every rule is scored against ground truth; "
            "this is never claimed as real client work.", body),
    ]
    path = OUT / "lakehouse_report_SAMPLE.pdf"
    SimpleDocTemplate(str(path), pagesize=A4,
                      title="P53 DuckDB Parquet Lakehouse (SAMPLE)",
                      author="Muhammad Hashir").build(story)
    print(f"report: {path.name}")
    return path


if __name__ == "__main__":
    build_report()
