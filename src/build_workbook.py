"""Dashboard workbook export: mart sheets + live-formula dashboard.

Values come from the gold marts; the Dashboard sheet computes its
headlines with Excel formulas over the mart sheets, so a client can
change a mart value and watch the dashboard move (and an auditor can
trace every number to its sheet).
"""
import json

import pandas as pd
from openpyxl import Workbook
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter

from pipeline import OUT

HDR = PatternFill("solid", fgColor="0F766E")
HDR_FONT = Font(color="FFFFFF", bold=True)
TITLE = Font(size=14, bold=True, color="0F766E")
BOLD = Font(bold=True)
MONEY = '#,##0'
PCT = '0.0'


def _sheet(wb, name, df, widths=None, money_cols=()):
    ws = wb.create_sheet(name)
    for j, col in enumerate(df.columns, 1):
        c = ws.cell(row=1, column=j, value=col)
        c.fill, c.font = HDR, HDR_FONT
    for i, row in enumerate(df.itertuples(index=False), 2):
        for j, val in enumerate(row, 1):
            c = ws.cell(row=i, column=j, value=val)
            if df.columns[j - 1] in money_cols:
                c.number_format = MONEY
    for j, col in enumerate(df.columns, 1):
        w = (widths or {}).get(col, max(13, len(str(col)) + 2))
        ws.column_dimensions[get_column_letter(j)].width = w
    ws.freeze_panes = "A2"
    ws.auto_filter.ref = ws.dimensions
    return ws


def build_workbook():
    summary = json.loads((OUT / "lakehouse_summary.json").read_text())
    monthly = pd.read_csv(OUT / "mart_monthly_SAMPLE.csv")
    cat = pd.read_csv(OUT / "mart_category_month_SAMPLE.csv")
    region = pd.read_csv(OUT / "mart_region_month_SAMPLE.csv")
    channel = pd.read_csv(OUT / "mart_channel_month_SAMPLE.csv")
    rfm = pd.read_csv(OUT / "mart_customer_rfm_SAMPLE.csv")
    cohort = pd.read_csv(OUT / "mart_cohort_retention_SAMPLE.csv")
    quar = pd.read_csv(OUT / "quarantine_SAMPLE.csv")

    wb = Workbook()
    ws = wb.active
    ws.title = "Dashboard"
    ws.column_dimensions["A"].width = 46
    ws.column_dimensions["B"].width = 24
    ws["A1"] = "Bahawalpur Home & Kitchen Wholesale — Lakehouse Dashboard"
    ws["A1"].font = TITLE
    ws["A2"] = ("SAMPLE delivery on synthetic data (seed 53). "
                "Headlines below are live Excel formulas over the mart sheets.")
    ws["A2"].alignment = Alignment(wrap_text=True)
    n = len(monthly) + 1  # last data row on Monthly
    first_month = str(monthly["order_month"].iloc[0])
    last_month = str(monthly["order_month"].iloc[-1])
    # count quarantined rows by the reason column, not order_line_id:
    # a blank-line-id quarantine row must still be counted
    qcol = get_column_letter(list(quar.columns).index(
        "quarantine_reason") + 1)
    rows = [
        (f"Total revenue {first_month} to {last_month} (PKR)",
         f"=SUM(Monthly!F2:F{n})", MONEY),
        ("Total margin (PKR)", f"=SUM(Monthly!G2:G{n})", MONEY),
        ("Margin % of revenue", "=IF(B4=0,0,B5/B4)", '0.0%'),
        ("Total orders", f"=SUM(Monthly!B2:B{n})", MONEY),
        ("Order lines (silver, cleaned)", f"=SUM(Monthly!C2:C{n})", MONEY),
        ("Avg order value (PKR)", "=IF(B7=0,0,B4/B7)", MONEY),
        (f"{last_month} revenue (PKR)", f"=Monthly!F{n}", MONEY),
        (f"{last_month} vs {first_month} revenue growth",
         f"=IF(Monthly!F2=0,0,Monthly!F{n}/Monthly!F2-1)", '0.0%'),
        ("Customers in RFM mart", f"=COUNTA(RFM!A2:A{len(rfm)+1})", MONEY),
        ("Quarantined raw rows",
         f"=COUNTA(Quarantine!{qcol}2:{qcol}{len(quar)+1})", MONEY),
    ]
    r = 4
    for label, formula, fmt in rows:
        ws.cell(row=r, column=1, value=label).font = BOLD
        c = ws.cell(row=r, column=2, value=formula)
        c.number_format = fmt
        r += 1
    notes = [
        "Jan-Mar revenue is GROSS: the discount_pct column only appears",
        "in the April drop (schema evolution). Apr-Jun revenue is net.",
        "Bronze = raw as landed. Silver = cleaned/deduped Parquet.",
        "Gold = DuckDB star schema + marts (these sheets).",
        f"Partition pruning: one-month query scans "
        f"{summary['pruning']['one_month']['files_scanned']} of "
        f"{summary['pruning']['one_month']['files_total']} silver files.",
        "DuckDB + Parquet is not Delta/Iceberg: no ACID time travel.",
        "Snapshot = manifest of files + hashes (see summary JSON).",
    ]
    r += 1
    for note in notes:
        ws.cell(row=r, column=1, value=note)
        r += 1

    _sheet(wb, "Monthly", monthly,
           money_cols=("revenue_pkr", "margin_pkr", "avg_order_value_pkr"))
    _sheet(wb, "CategoryMonth", cat, money_cols=("revenue_pkr", "margin_pkr"))
    _sheet(wb, "RegionMonth", region, money_cols=("revenue_pkr", "margin_pkr"))
    _sheet(wb, "ChannelMonth", channel, money_cols=("revenue_pkr",))
    # full RFM mart, not a top-100 cut: the dashboard count
    # formula and the client call list both need every row
    _sheet(wb, "RFM", rfm, money_cols=("revenue_pkr",))
    _sheet(wb, "Cohort", cohort)
    _sheet(wb, "Quarantine", quar)

    bench = summary["benchmark"]
    bdf = pd.DataFrame([
        ["DuckDB on partitioned Parquet (median ms)", bench["duckdb_parquet_ms"]],
        ["pandas on flat CSV (median ms)", bench["pandas_csv_ms"]],
        ["SQLite table query (median ms)", bench["sqlite_ms"]],
        ["SQLite one-time load (ms)", bench["sqlite_load_ms_once"]],
        ["One-month DuckDB Parquet (median ms)", bench["one_month_duckdb_parquet_ms"]],
        ["One-month pandas CSV (median ms)", bench["one_month_pandas_csv_ms"]],
        ["Raw files (bytes)", bench["raw_order_files_bytes"]],
        ["Bronze Parquet (bytes)", bench["bronze_orders_parquet_bytes"]],
        ["Silver flat CSV (bytes)", bench["silver_flat_csv_bytes"]],
        ["Silver Parquet (bytes)", bench["silver_orders_parquet_bytes"]],
    ], columns=["measure", "value"])
    _sheet(wb, "Benchmark", bdf, widths={"measure": 44, "value": 18})

    path = OUT / "lakehouse_workbook_SAMPLE.xlsx"
    wb.save(path)
    print(f"workbook: {path.name} sheets={wb.sheetnames}")
    return path


if __name__ == "__main__":
    build_workbook()
