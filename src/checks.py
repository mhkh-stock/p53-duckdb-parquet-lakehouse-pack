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
from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo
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
    customers = {r["customer_id"].strip(): r for r in
                 csv.DictReader(open(RAW / "customers_SAMPLE.csv"))}
    products = {r["product_id"].strip(): r for r in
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
    qty_re = re.compile(r"^[+-]?(\d{1,3}(,\d{3})+|\d+)(\.0+)?\s*(pcs)?$",
                        re.I)
    price_re = re.compile(
        r"^[+-]?(rs\.?|pkr)?\s*[+-]?(\d{1,3}(,\d{3})+|\d+)"
        r"(\.\d{1,2})?$", re.I)
    disc_re = re.compile(r"^[+-]?\d+(\.\d{1,2})?\s*%?$")
    for seq, source_month, r in rows:
        def field(k):
            v = r.get(k)
            return v.strip() if isinstance(v, str) else v
        line_id, order_id = field("order_line_id"), field("order_id")
        cust, prod = field("customer_id"), field("product_id")
        channel = (field("channel") or "").lower() or None
        qty_s = field("qty") or ""
        qty = (int(re.sub(r"(?i)\s*pcs$", "", qty_s).replace(",", "")
                   .split(".")[0])
               if qty_re.match(qty_s) else None)
        price_s = field("unit_price_pkr") or ""
        price = (Decimal(re.sub(r"(?i)rs\.?|pkr|,|\s", "", price_s))
                 if price_re.match(price_s) else None)
        date_s = field("order_date") or ""
        try:
            if re.search(r"(Z|[+-]\d{2}:\d{2})$", date_s):
                odate = (datetime.fromisoformat(
                    date_s.replace("Z", "+00:00"))
                    .astimezone(ZoneInfo("Asia/Karachi")).date())
            elif "/" in date_s:
                odate = datetime.strptime(date_s, "%d/%m/%Y").date()
            else:
                odate = date.fromisoformat(date_s[:10])
                if len(date_s) > 10 and date_s[10] not in "T ":
                    odate = None
        except ValueError:
            odate = None
        disc_s = field("discount_pct")
        discount, disc_invalid = None, False
        if disc_s not in (None, ""):
            if disc_re.match(disc_s):
                discount = Decimal(disc_s.replace("%", "").strip())
            else:
                disc_invalid = True
        reason = None
        if not line_id:
            reason = "null_order_line_id"
        elif not order_id:
            reason = "null_order_id"
        elif not cust:
            reason = "null_customer_id"
        elif not prod:
            reason = "null_product_id"
        elif not channel:
            reason = "null_channel"
        elif odate is None:
            reason = "bad_order_date"
        elif qty is None:
            reason = "invalid_qty"
        elif qty <= 0:
            reason = "negative_qty"
        elif price is None:
            reason = "invalid_price"
        elif price <= 0:
            reason = "nonpositive_price"
        elif cust not in customers:
            reason = "orphan_customer_id"
        elif prod not in products:
            reason = "orphan_product_id"
        elif disc_invalid:
            reason = "invalid_discount"
        elif discount is not None and not 0 <= discount <= 100:
            reason = "discount_out_of_range"
        if reason:
            reasons[reason] += 1
            continue
        if qty_s.lower().endswith("pcs"):
            drift_qty += 1
        if price_s.lower().startswith(("rs", "pkr")):
            drift_price += 1
        valid.append({
            "seq": seq, "source_month": source_month,
            "order_line_id": line_id, "order_id": order_id,
            "order_date": odate, "order_month": odate.strftime("%Y-%m"),
            "customer_id": cust, "product_id": prod,
            "channel": channel, "qty": qty, "price": price,
            "discount": discount if discount is not None else Decimal(0),
            "discount_known": discount is not None,
            "revenue": (Decimal(qty) * price
                        * (100 - (discount or Decimal(0))) / 100),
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
                    "channel", "qty", "price", "discount",
                    "discount_known"))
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
                      / bench["bronze_orders_parquet_bytes"], 2)) < 0.01)
    check("silver csv->parquet ratio recomputed",
          abs(bench["silver_csv_to_parquet_ratio"]
              - round(bench["silver_flat_csv_bytes"]
                      / bench["silver_orders_parquet_bytes"], 2)) < 0.01)
    check("parquet smaller than raw",
          bench["bronze_orders_parquet_bytes"] < bench["raw_order_files_bytes"])

    # --- deliverables ---
    wb = load_workbook(OUT / "lakehouse_workbook_SAMPLE.xlsx")
    eq("workbook sheets", wb.sheetnames,
       ["Dashboard", "Monthly", "CategoryMonth", "RegionMonth",
        "ChannelMonth", "RFM", "Cohort", "Quarantine", "Benchmark"])
    dash = wb["Dashboard"]
    check("dashboard total revenue is live formula",
          str(dash["B4"].value).startswith("=SUM(Monthly!F"))
    check("dashboard margin pct is live formula",
          dash["B6"].value == "=IF(B4=0,0,B5/B4)")
    eq("workbook RFM sheet carries every RFM customer",
       wb["RFM"].max_row - 1, len(rfm))
    check("dashboard RFM count formula covers the full sheet",
          dash["B12"].value == f"=COUNTA(RFM!A2:A{len(rfm) + 1})",
          str(dash["B12"].value))
    check("dashboard quarantine count uses the reason column",
          str(dash["B13"].value).startswith("=COUNTA(Quarantine!I"),
          str(dash["B13"].value))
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
    eq("LICENSE sha256 is the canonical all-rights-reserved text",
       hashlib.sha256(lic).hexdigest(),
       "a9558a36a46a778cbe40c70efaaddab24a02b3160e84227e4c5f5bdcd4a52893")
    canon = ROOT.parents[3] / "LICENSE-all-rights-reserved.txt"
    if canon.exists():  # Hashir's workspace only; absent in a clone
        eq("LICENSE byte-identical canonical",
           hashlib.sha256(lic).hexdigest(),
           hashlib.sha256(canon.read_bytes()).hexdigest())
    eq("LICENSE 270 bytes", len(lic), 270)
    check("no duckdb file in outputs",
          not list(OUT.glob("*.duckdb")) and not list(OUT.glob("*.db")))
    total_size = sum(p.stat().st_size for p in ROOT.rglob("*") if p.is_file()
                     and not {"processed", ".git", "__pycache__"}
                     & set(p.parts))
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


        # --- regression variants (bugs found in the 18 Dec review) ---
        def variant_raises(name, mutate, exc_type, needle):
            raw = td / name / "raw"
            shutil.copytree(RAW, raw)
            mutate(raw)
            try:
                pipeline.run_pipeline(
                    raw_dir=raw, lake_dir=td / name / "lake",
                    db_path=td / name / "lake.duckdb",
                    out_dir=td / name / "out")
            except exc_type as exc:
                check(f"{name} stops with a clear error",
                      needle in str(exc), str(exc)[:160])
            except Exception as exc:  # wrong failure mode is a failure
                check(f"{name} stops with a clear error", False,
                      f"wrong exception {type(exc).__name__}: {exc}")
            else:
                check(f"{name} stops with a clear error", False,
                      "pipeline ran to completion")

        # crafted messy rows appended to June: every expected delta
        # below is hand-computed, not derived from the pipeline
        def messy(raw):
            june = raw / "orders_2026-06_SAMPLE.csv"
            rows = [
                # valid after repair / normalisation
                [" LX001 ", " OX001 ", "2026-06-10", " C0001 ", " P0001 ",
                 " Online ", "2", "1000", "10"],
                ["LX002", "OX002", "2026-06-10", "C0001", "P0001",
                 "wholesale", "1,200", "100", "0"],
                ["LX003", "OX003", "2026-06-10", "C0001", "P0001",
                 "retail", "2", "Rs. 1,250.50", "0"],
                ["LX004", "OX004", "2026-06-10", "C0001", "P0001",
                 "retail", "1", "1000", "10.5%"],
                ["LX005", "OX005", "15/06/2026", "C0001", "P0001",
                 "retail", "1", "100", "0"],
                ["LX006", "OX006", "2026-07-01T00:30:00+05:00", "C0001",
                 "P0001", "online", "1", "100", "0"],
                ["LX007", "OX007", "2026-06-30T23:30:00-05:00", "C0001",
                 "P0001", "online", "1", "100", "0"],
                ["LX008", "OX008", "2026-06-10", "C0001", "P0001",
                 "wholesale", "100000", "100000", "0"],
                # quarantined, one named reason each
                ["", "OX101", "2026-06-10", "C0001", "P0001",
                 "retail", "1", "100", "0"],
                ["LX102", "", "2026-06-10", "C0001", "P0001",
                 "retail", "1", "100", "0"],
                ["LX103", "OX103", "2026-06-10", "C0001", "P0001",
                 "", "1", "100", "0"],
                ["LX104", "OX104", "2026-06-10", "C0001", "P0001",
                 "retail", "12.5", "100", "0"],
                ["LX105", "OX105", "2026-06-10", "C0001", "P0001",
                 "retail", "0.5", "100", "0"],
                ["LX106", "OX106", "2026-06-10", "C0001", "P0001",
                 "retail", "1", "10.999", "0"],
                ["LX107", "OX107", "2026-06-10", "C0001", "P0001",
                 "retail", "1", "abc", "0"],
                ["LX108", "OX108", "2026-06-10", "C0001", "P0001",
                 "retail", "1", "100", "abc"],
                ["LX109", "OX109", "2026-06-10", "C0001", "P0001",
                 "retail", "1", "100", "1000"],
                ["LX110", "OX110", "2026-06-10", "C0001", "P0001",
                 "retail", "1", "100", "-5"],
            ]
            with open(june, "a", newline="") as f:
                csv.writer(f).writerows(rows)
        again = variant("messy", messy)
        eq("messy rows: silver delta", again["silver_rows"],
           summary["silver_rows"] + 8)
        check("messy rows: revenue delta exact (decimal, no rounding, "
              "no INT32 overflow)",
              abs(again["silver_revenue_pkr"]
                  - summary["silver_revenue_pkr"]
                  - 10_000_125_496) < 0.01,
              str(again["silver_revenue_pkr"]))
        for reason, delta in (("null_order_line_id", 1),
                              ("null_order_id", 1), ("null_channel", 1),
                              ("invalid_qty", 2), ("invalid_price", 2),
                              ("invalid_discount", 1),
                              ("discount_out_of_range", 2)):
            eq(f"messy rows: {reason} quarantined",
               again["quarantine_by_reason"].get(reason, 0),
               summary["quarantine_by_reason"].get(reason, 0) + delta)
        eq("messy rows: timezone dates land in Karachi month",
           again["silver_by_month"].get("2026-07"), 2)
        eq("messy rows: future-dated counted separately",
           again["future_dated_rows"], 2)
        eq("messy rows: invalid discount is not 'unknown'",
           again["discount_unknown_rows"],
           summary["discount_unknown_rows"])
        messy_con = duckdb.connect()
        row = messy_con.execute(
            "SELECT channel, qty, unit_price_pkr FROM read_parquet("
            f"'{td}/messy/lake/silver/orders/**/*.parquet',"
            " hive_partitioning=true)"
            " WHERE order_line_id = 'LX001'").fetchone()
        eq("messy rows: keys trimmed, channel normalised", row,
           ("online", 2, Decimal("1000.00")))

        # BOM headers (Excel-saved CSV) must not silently eat a month
        def bom(raw):
            for name in ("orders_2026-06_SAMPLE.csv",
                         "customers_SAMPLE.csv"):
                path = raw / name
                path.write_bytes(b"\xef\xbb\xbf" + path.read_bytes())
        again = variant("bom", bom)
        eq("BOM headers: silver unchanged", again["silver_rows"],
           summary["silver_rows"])
        check("BOM headers: revenue unchanged",
              abs(again["silver_revenue_pkr"]
                  - summary["silver_revenue_pkr"]) < 0.01)

        # exact duplicate dimension rows: deduped, gold not multiplied
        def dup_dims(raw):
            for name in ("customers_SAMPLE.csv", "products_SAMPLE.csv"):
                path = raw / name
                lines = path.read_text().splitlines()
                path.write_text("\n".join(lines + [lines[1]]) + "\n")
        again = variant("dupdims", dup_dims)
        eq("duplicate dims removed and counted",
           again["dimension_duplicates_removed"],
           {"customers": 1, "products": 1})
        check("duplicate dims: gold revenue = silver revenue",
              abs(again["gold_revenue_pkr"]
                  - again["silver_revenue_pkr"]) < 0.01,
              f"{again['gold_revenue_pkr']} vs "
              f"{again['silver_revenue_pkr']}")

        # structural defects stop loudly, never silently
        def dim_conflict(raw):
            path = raw / "customers_SAMPLE.csv"
            lines = path.read_text().splitlines()
            changed = lines[1].replace("Central Punjab", "Sindh") \
                if "Central Punjab" in lines[1] else lines[1] + "x"
            path.write_text("\n".join(lines + [changed]) + "\n")
        variant_raises("dimconflict", dim_conflict, ValueError,
                       "conflicting duplicate")
        def dim_bad_cost(raw):
            path = raw / "products_SAMPLE.csv"
            rows = list(csv.DictReader(open(path)))
            rows[0]["unit_cost_pkr"] = "abc"
            with open(path, "w", newline="") as f:
                w = csv.DictWriter(f, fieldnames=list(rows[0]))
                w.writeheader(); w.writerows(rows)
        variant_raises("dimbadcost", dim_bad_cost, ValueError,
                       "non-numeric unit_cost_pkr")
        variant_raises(
            "renamedcol",
            lambda raw: (raw / "orders_2026-06_SAMPLE.csv").write_text(
                (raw / "orders_2026-06_SAMPLE.csv").read_text()
                .replace(",qty,", ",quantity,", 1)),
            ValueError, "missing required column")
        variant_raises("missingmonth",
                       lambda raw: (raw / "orders_2026-03_SAMPLE.csv")
                       .unlink(),
                       FileNotFoundError, "missing raw input")
        variant_raises("corruptjson",
                       lambda raw: (raw
                                    / "api_orders_2026-06_SAMPLE.json")
                       .write_text("{oops"),
                       ValueError, "not valid JSON")
        variant_raises("extramonth",
                       lambda raw: shutil.copy(
                           raw / "orders_2026-06_SAMPLE.csv",
                           raw / "orders_2026-07_SAMPLE.csv"),
                       ValueError, "unexpected order file")
        def all_empty(raw):
            for month in MONTHS:
                path = raw / f"orders_{month}_SAMPLE.csv"
                path.write_text(path.read_text().splitlines()[0] + "\n")
            api = raw / "api_orders_2026-06_SAMPLE.json"
            doc = json.loads(api.read_text()); doc["orders"] = []
            api.write_text(json.dumps(doc))
        variant_raises("allempty", all_empty, ValueError,
                       "no valid order lines")

        # empty final month: pruning proof follows the partitions
        # that exist (latest = May, 1 of 5), never a hard-coded June
        def empty_june(raw):
            path = raw / "orders_2026-06_SAMPLE.csv"
            path.write_text(path.read_text().splitlines()[0] + "\n")
            api = raw / "api_orders_2026-06_SAMPLE.json"
            doc = json.loads(api.read_text()); doc["orders"] = []
            api.write_text(json.dumps(doc))
        again = variant("emptyjune", empty_june)
        check("empty June: no June silver partition",
              "2026-06" not in again["silver_by_month"])
        eq("empty June: pruning is 1 of 5", again["pruning"]["one_month"],
           {"files_scanned": 1, "files_total": 5})

        # apostrophe in the lake path (a client's own folder name)
        raw = td / "apos" / "raw"
        shutil.copytree(RAW, raw)
        again = pipeline.run_pipeline(
            raw_dir=raw, lake_dir=td / "hashir's lake",
            db_path=td / "apos" / "lake.duckdb",
            out_dir=td / "apos" / "out")
        eq("apostrophe lake path: silver unchanged",
           again["silver_rows"], summary["silver_rows"])

        # large-ish: 30k extra valid lines on top of the SAMPLE
        def large(raw):
            with open(raw / "orders_2026-06_SAMPLE.csv", "a",
                      newline="") as f:
                w = csv.writer(f)
                for i in range(30_000):
                    w.writerow([f"LX{100000 + i}", f"OX{100000 + i}",
                                "2026-06-15", "C0001", "P0001",
                                "wholesale", "1", "100", "0"])
        again = variant("large", large)
        eq("large variant: silver delta", again["silver_rows"],
           summary["silver_rows"] + 30_000)
        check("large variant: revenue delta",
              abs(again["silver_revenue_pkr"]
                  - summary["silver_revenue_pkr"] - 3_000_000) < 0.01)

        # corrupt silver Parquet self-heals on rerun (bronze/silver
        # are rebuilt from raw every run; the lake is not an input)
        raw = td / "heal" / "raw"
        shutil.copytree(RAW, raw)
        heal = dict(raw_dir=raw, lake_dir=td / "heal" / "lake",
                    db_path=td / "heal" / "lake.duckdb",
                    out_dir=td / "heal" / "out")
        pipeline.run_pipeline(**heal)
        victim = next((td / "heal" / "lake" / "silver" / "orders")
                      .rglob("*.parquet"))
        victim.write_bytes(b"not parquet at all")
        again = pipeline.run_pipeline(**heal)
        eq("corrupt silver parquet: rerun rebuilds it",
           again["silver_rows"], summary["silver_rows"])

        # RFM quintiles are deterministic across identical rebuilds
        rfm_runs = []
        for i in range(2):
            gold = pipeline.build_gold(
                db_path=td / f"rfm{i}.duckdb", out_dir=None)
            rfm_runs.append(gold.execute(
                "SELECT customer_id, r_score, f_score, m_score,"
                " segment_label FROM mart_customer_rfm"
                " ORDER BY customer_id").fetchall())
            gold.close()
        eq("RFM scores identical across rebuilds", rfm_runs[0],
           rfm_runs[1])
        eq("RFM segments cover every customer",
           len(rfm_runs[0]), len(rfm))

    print(f"checks: {COUNT - len(FAILURES)}/{COUNT} passed")
    if FAILURES:
        print("FAILURES:", *FAILURES, sep="\n  ")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
