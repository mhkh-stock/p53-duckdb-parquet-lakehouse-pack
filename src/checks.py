"""Independent verification for P53.

Headline numbers are recomputed a second way in plain Python from
the raw files (no DuckDB, no pipeline code), then reconciled
bronze -> silver -> gold, scored against the planted-defect ledger,
and stress-tested with variant inputs (empty month, schema drift,
duplicate re-drop, full rebuild idempotency).
"""
import csv
import hashlib
import json
import re
import shutil
import sys
import tempfile
from collections import Counter, defaultdict
from datetime import date
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import duckdb
import pyarrow.parquet as pq
from openpyxl import load_workbook

import pipeline
from pipeline import LAKE, MONTHS, OUT, RAW, ROOT

FAILURES = []
COUNT = 0


def check(name, cond, detail=""):
    global COUNT
    COUNT += 1
    if not cond:
        FAILURES.append(f"{name} {detail}")
        print(f"FAIL {name} {detail}")


def eq(name, got, want):
    check(name, got == want, f"got={got!r} want={want!r}")


# ---------- independent recompute (plain Python, raw files only) ----------
def independent():
    customers = {r["customer_id"]: r for r in
                 csv.DictReader(open(RAW / "customers_SAMPLE.csv"))}
    products = {r["product_id"]: r for r in
                csv.DictReader(open(RAW / "products_SAMPLE.csv"))}
    rows, seq = [], 0
    for month in MONTHS:
        for r in csv.DictReader(open(RAW / f"orders_{month}_SAMPLE.csv")):
            seq += 1
            rows.append((seq, month, r))
    api = json.loads((RAW / "api_orders_2026-06_SAMPLE.json")
                     .read_text())["orders"]
    for r in api:
        seq += 1
        rows.append((seq, "2026-06",
                     {k: str(v) for k, v in r.items()}))

    reasons, valid = Counter(), []
    drift_qty = drift_price = 0
    for seq, source_month, r in rows:
        def blank(k):
            return r.get(k) in (None, "")
        qty_m = re.match(r"^(-?\d+)", (r.get("qty") or "").strip())
        qty = int(qty_m.group(1)) if qty_m else None
        price_s = (r.get("unit_price_pkr") or "").replace("Rs", "") \
            .replace(",", "").strip()
        price = int(price_s) if price_s.lstrip("-").isdigit() else None
        try:
            odate = date.fromisoformat((r.get("order_date") or "").strip())
        except ValueError:
            odate = None
        discount = (int(r["discount_pct"])
                    if r.get("discount_pct") not in (None, "") else None)
        reason = None
        if blank("customer_id"):
            reason = "null_customer_id"
        elif blank("product_id"):
            reason = "null_product_id"
        elif odate is None:
            reason = "bad_order_date"
        elif qty is None or qty <= 0:
            reason = "negative_qty"
        elif price is None or price <= 0:
            reason = "nonpositive_price"
        elif r["customer_id"] not in customers:
            reason = "orphan_customer_id"
        elif r["product_id"] not in products:
            reason = "orphan_product_id"
        elif discount is not None and not 0 <= discount <= 100:
            reason = "discount_out_of_range"
        if reason:
            reasons[reason] += 1
            continue
        if "pcs" in (r.get("qty") or ""):
            drift_qty += 1
        if (r.get("unit_price_pkr") or "").startswith("Rs"):
            drift_price += 1
        valid.append({
            "seq": seq, "source_month": source_month,
            "order_line_id": r["order_line_id"], "order_id": r["order_id"],
            "order_date": odate, "order_month": odate.strftime("%Y-%m"),
            "customer_id": r["customer_id"], "product_id": r["product_id"],
            "channel": r["channel"], "qty": qty, "price": price,
            "discount": discount or 0, "discount_known": discount is not None,
            "revenue": Decimal(qty * price * (100 - (discount or 0))) / 100,
        })
    kept = {}
    for v in valid:  # latest ingest wins
        kept[v["order_line_id"]] = v
    exact = conflicting = 0
    for v in valid:
        k = kept[v["order_line_id"]]
        if v is k:
            continue
        same = all(v[f] == k[f] for f in
                   ("order_id", "order_date", "customer_id", "product_id",
                    "channel", "qty", "price", "discount"))
        if same:
            exact += 1
        else:
            conflicting += 1
    silver = list(kept.values())
    return {
        "raw_rows": len(rows), "reasons": dict(reasons),
        "drift_qty": drift_qty, "drift_price": drift_price,
        "exact": exact, "conflicting": conflicting, "silver": silver,
        "customers": customers, "products": products,
        "revenue": sum(v["revenue"] for v in silver),
    }


def main():
    ind = independent()
    summary = json.loads((OUT / "lakehouse_summary.json").read_text())
    ledger = {r["defect"]: int(r["planted_rows"]) for r in
              csv.DictReader(open(RAW / "planted_defects_SAMPLE.csv"))}

    # --- planted ground truth vs pipeline detection ---
    for reason in ("null_customer_id", "null_product_id", "bad_order_date",
                   "negative_qty", "nonpositive_price", "orphan_customer_id",
                   "orphan_product_id", "discount_out_of_range"):
        eq(f"planted {reason}", summary["quarantine_by_reason"].get(reason),
           ledger[reason])
        eq(f"independent {reason}", ind["reasons"].get(reason), ledger[reason])
    eq("exact dupes = planted + api redrop",
       summary["exact_duplicates_removed"],
       ledger["exact_duplicate"] + ledger["api_redrop_duplicate"])
    eq("conflicting dupes", summary["conflicting_duplicates_removed"],
       ledger["conflicting_duplicate"])
    eq("qty drift repaired", summary["qty_type_drift_repaired"],
       ledger["qty_type_drift"])
    eq("price drift repaired", summary["price_type_drift_repaired"],
       ledger["price_type_drift"])
    eq("late arriving = planted late + conflicting winners",
       summary["late_arriving_rows"],
       ledger["late_arriving"] + ledger["conflicting_duplicate"])

    # --- reconciliation bronze -> silver -> gold ---
    eq("bronze rows", summary["bronze_rows"], ind["raw_rows"])
    eq("silver rows", summary["silver_rows"], len(ind["silver"]))
    eq("bronze = quarantine + dupes + silver", summary["bronze_rows"],
       summary["quarantined_rows"] + summary["exact_duplicates_removed"]
       + summary["conflicting_duplicates_removed"] + summary["silver_rows"])
    check("silver revenue = independent",
          abs(summary["silver_revenue_pkr"] - float(ind["revenue"])) < 0.01,
          f"{summary['silver_revenue_pkr']} vs {ind['revenue']}")
    eq("fact rows = silver rows", summary["fact_rows"], summary["silver_rows"])
    check("gold revenue = silver revenue",
          abs(summary["gold_revenue_pkr"] - summary["silver_revenue_pkr"]) < 0.01)
    by_month = Counter(v["order_month"] for v in ind["silver"])
    eq("silver by month", summary["silver_by_month"], dict(sorted(by_month.items())))
    eq("discount unknown rows", summary["discount_unknown_rows"],
       sum(1 for v in ind["silver"] if not v["discount_known"]))

    # --- parquet lake structure / schema evolution ---
    bronze_files = sorted((LAKE / "bronze" / "orders").rglob("*.parquet"))
    silver_files = sorted((LAKE / "silver" / "orders").rglob("*.parquet"))
    eq("bronze partitions", len(bronze_files), 6)
    eq("silver partitions", len(silver_files), 6)
    for f in bronze_files:
        month = f.parent.name.split("=")[1]
        cols = pq.read_schema(f).names
        if month < "2026-04":
            check(f"bronze {month} has no discount_pct",
                  "discount_pct" not in cols, str(cols))
        else:
            check(f"bronze {month} has discount_pct",
                  "discount_pct" in cols, str(cols))
    con = duckdb.connect()
    for f in silver_files:
        month = f.parent.name.split("=")[1]
        n = con.execute(f"SELECT COUNT(*) FROM read_parquet('{f}')").fetchone()[0]
        eq(f"silver partition {month} rows", n, by_month[month])
    # every silver order_line_id unique, keys valid
    glob = f"{LAKE}/silver/orders/**/*.parquet"
    eq("silver ids unique", con.execute(
        f"SELECT COUNT(*) - COUNT(DISTINCT order_line_id)"
        f" FROM read_parquet('{glob}', hive_partitioning=true)").fetchone()[0], 0)
    eq("pruning one month", summary["pruning"]["one_month"],
       {"files_scanned": 1, "files_total": 6})
    eq("pruning all months", summary["pruning"]["all_months"],
       {"files_scanned": 6, "files_total": 6})

    # --- marts vs independent aggregates ---
    def read_csv(name):
        return list(csv.DictReader(open(OUT / name)))
    monthly = read_csv("mart_monthly_SAMPLE.csv")
    eq("mart_monthly rows", len(monthly), 6)
    for r in monthly:
        rows = [v for v in ind["silver"] if v["order_month"] == r["order_month"]]
        eq(f"monthly {r['order_month']} lines", int(r["order_lines"]), len(rows))
        eq(f"monthly {r['order_month']} orders", int(r["orders"]),
           len({v["order_id"] for v in rows}))
        check(f"monthly {r['order_month']} revenue",
              abs(float(r["revenue_pkr"])
                  - float(sum(v["revenue"] for v in rows))) < 0.01)
        eq(f"monthly {r['order_month']} discount flag",
           r["discount_known_all_lines"],
           str(all(v["discount_known"] for v in rows)).lower())
    cat_rev = defaultdict(Decimal)
    for v in ind["silver"]:
        cat_rev[ind["products"][v["product_id"]]["category"]] += v["revenue"]
    cat_csv = defaultdict(float)
    for r in read_csv("mart_category_month_SAMPLE.csv"):
        cat_csv[r["category"]] += float(r["revenue_pkr"])
    for cat, rev in cat_rev.items():
        check(f"category {cat} revenue", abs(cat_csv[cat] - float(rev)) < 0.01)
    reg_rev = defaultdict(Decimal)
    for v in ind["silver"]:
        reg_rev[ind["customers"][v["customer_id"]]["region"]] += v["revenue"]
    reg_csv = defaultdict(float)
    for r in read_csv("mart_region_month_SAMPLE.csv"):
        reg_csv[r["region"]] += float(r["revenue_pkr"])
    for reg, rev in reg_rev.items():
        check(f"region {reg} revenue", abs(reg_csv[reg] - float(rev)) < 0.01)
    rfm = read_csv("mart_customer_rfm_SAMPLE.csv")
    eq("rfm customers", len(rfm),
       len({v["customer_id"] for v in ind["silver"]}))
    check("rfm revenue total",
          abs(sum(float(r["revenue_pkr"]) for r in rfm)
              - float(ind["revenue"])) < 0.01)
    check("rfm scores in 1..5", all(
        1 <= int(r[s]) <= 5 for r in rfm
        for s in ("r_score", "f_score", "m_score")))
    cohort = read_csv("mart_cohort_retention_SAMPLE.csv")
    check("cohort offset 0 retention 100",
          all(float(r["retention_pct"]) == 100.0 for r in cohort
              if int(r["month_offset"]) == 0))
    quar = read_csv("quarantine_SAMPLE.csv")
    eq("quarantine csv rows", len(quar), summary["quarantined_rows"])
    eq("quarantine csv reasons",
       dict(Counter(r["quarantine_reason"] for r in quar)),
       summary["quarantine_by_reason"])

    # --- benchmark honesty ---
    bench = summary["benchmark"]
    for total in bench["engine_totals_pkr"]:
        check("benchmark engine total = silver revenue",
              abs(total - summary["silver_revenue_pkr"]) < 0.01, str(total))
    check("raw->bronze ratio recomputed",
          abs(bench["raw_to_bronze_ratio"]
              - round(bench["raw_order_files_bytes"]
                      / bench["bronze_parquet_bytes"], 2)) < 0.01)
    check("silver csv->parquet ratio recomputed",
          abs(bench["silver_csv_to_parquet_ratio"]
              - round(bench["silver_flat_csv_bytes"]
                      / bench["silver_parquet_bytes"], 2)) < 0.01)
    check("parquet smaller than raw",
          bench["bronze_parquet_bytes"] < bench["raw_order_files_bytes"])

    # --- deliverables ---
    wb = load_workbook(OUT / "lakehouse_workbook_SAMPLE.xlsx")
    eq("workbook sheets", wb.sheetnames,
       ["Dashboard", "Monthly", "CategoryMonth", "RegionMonth",
        "ChannelMonth", "RFM", "Cohort", "Quarantine", "Benchmark"])
    dash = wb["Dashboard"]
    check("dashboard total revenue is live formula",
          str(dash["B4"].value).startswith("=SUM(Monthly!F"))
    check("dashboard margin pct is live formula", dash["B6"].value == "=B5/B4")
    monthly_ws = wb["Monthly"]
    sheet_rev = sum(monthly_ws.cell(row=i, column=6).value
                    for i in range(2, 8))
    check("workbook monthly revenue = summary",
          abs(sheet_rev - summary["silver_revenue_pkr"]) < 0.01)
    for name in ("lakehouse_report_SAMPLE.pdf", "monthly_revenue.png",
                 "category_revenue.png", "region_revenue.png",
                 "benchmark.png"):
        p = OUT / name
        check(f"{name} exists and non-trivial",
              p.exists() and p.stat().st_size > 5000,
              str(p.stat().st_size if p.exists() else "missing"))
    lic = (ROOT / "LICENSE").read_bytes()
    canon = (ROOT.parents[3] / "LICENSE-all-rights-reserved.txt").read_bytes()
    eq("LICENSE byte-identical canonical", hashlib.sha256(lic).hexdigest(),
       hashlib.sha256(canon).hexdigest())
    eq("LICENSE 270 bytes", len(lic), 270)
    check("no duckdb file in outputs",
          not list(OUT.glob("*.duckdb")) and not list(OUT.glob("*.db")))
    total_size = sum(p.stat().st_size for p in ROOT.rglob("*") if p.is_file()
                     and "processed" not in p.parts)
    check("project size < 5MB excl. rebuildable db", total_size < 5_000_000,
          str(total_size))

    # --- variant inputs + idempotency (temp lakes, real pipeline) ---
    with tempfile.TemporaryDirectory() as td:
        td = Path(td)

        def variant(name, mutate):
            raw = td / name / "raw"
            shutil.copytree(RAW, raw)
            mutate(raw)
            return pipeline.run_pipeline(
                raw_dir=raw, lake_dir=td / name / "lake",
                db_path=td / name / "lake.duckdb", out_dir=td / name / "out")

        # full rebuild: identical counts/totals (idempotent)
        again = variant("rebuild", lambda raw: None)
        eq("rebuild silver rows", again["silver_rows"], summary["silver_rows"])
        check("rebuild revenue identical",
              abs(again["silver_revenue_pkr"]
                  - summary["silver_revenue_pkr"]) < 0.01)
        eq("rebuild quarantine", again["quarantine_by_reason"],
           summary["quarantine_by_reason"])

        # duplicate re-drop: whole June CSV appended again
        def redrop(raw):
            june = raw / "orders_2026-06_SAMPLE.csv"
            lines = june.read_text().splitlines()
            june.write_text("\n".join(lines + lines[1:]) + "\n")
        again = variant("redrop", redrop)
        eq("re-drop silver rows unchanged", again["silver_rows"],
           summary["silver_rows"])
        check("re-drop revenue unchanged",
              abs(again["silver_revenue_pkr"]
                  - summary["silver_revenue_pkr"]) < 0.01)

        # empty month: February file has header only
        def empty_feb(raw):
            feb = raw / "orders_2026-02_SAMPLE.csv"
            feb.write_text(feb.read_text().splitlines()[0] + "\n")
        again = variant("emptyfeb", empty_feb)
        check("empty month runs, silver shrinks",
              again["silver_rows"] < summary["silver_rows"])
        # Feb-dated conflicting copies inside the March file survive
        # as the only Feb rows: exactly the 5 planted copies.
        eq("empty month: only Mar-file Feb copies remain",
           again["silver_by_month"].get("2026-02", 0), 5)

        # schema drift: unknown extra column in June
        def drift(raw):
            june = raw / "orders_2026-06_SAMPLE.csv"
            lines = june.read_text().splitlines()
            lines = [lines[0] + ",sales_rep"] + [l + ",Ali" for l in lines[1:]]
            june.write_text("\n".join(lines) + "\n")
        again = variant("drift", drift)
        eq("schema drift silver unchanged", again["silver_rows"],
           summary["silver_rows"])

    print(f"checks: {COUNT - len(FAILURES)}/{COUNT} passed")
    if FAILURES:
        print("FAILURES:", *FAILURES, sep="\n  ")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
