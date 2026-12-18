"""P53 lakehouse pipeline: raw files -> bronze Parquet -> silver
Parquet -> gold DuckDB star schema + marts -> CSV exports.

Real DuckDB + real Parquet (hive-partitioned by month). Bronze keeps
every value as text exactly as it landed, plus lineage columns.
Silver is typed/cleaned/deduplicated with a quarantine list.
Gold is SQL (sql/*.sql) executed by DuckDB. The .duckdb file is a
rebuildable cache and is never shipped; the Parquet lake is the data.
"""
import csv
import hashlib
import json
import re
import shutil
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw"
LAKE = ROOT / "data" / "lake"
OUT = ROOT / "outputs"
DB_PATH = ROOT / "data" / "processed" / "lakehouse.duckdb"
MONTHS = ["2026-01", "2026-02", "2026-03", "2026-04", "2026-05", "2026-06"]
ORDER_FIELDS = ["order_line_id", "order_id", "order_date", "customer_id",
                "product_id", "channel", "qty", "unit_price_pkr",
                "discount_pct"]


def read_raw_orders(raw_dir=RAW):
    """All order lines as text + lineage, in ingest order.

    Ingest order is the dedupe tie-breaker: monthly CSVs Jan->Jun,
    then the JSON API drop last (it re-drops June lines).
    """
    rows, seq = [], 0
    for month in MONTHS:
        path = Path(raw_dir) / f"orders_{month}_SAMPLE.csv"
        with open(path, newline="") as f:
            for r in csv.DictReader(f):
                seq += 1
                row = {k: (r.get(k) if r.get(k) not in ("", None) else None)
                       for k in ORDER_FIELDS}
                # blank customer/product must stay visible as NULL key;
                # blank order_date likewise. Keep '' -> None uniformly.
                row.update(_source_file=path.name, source_month=month,
                           _ingest_seq=seq)
                rows.append(row)
    api_path = Path(raw_dir) / "api_orders_2026-06_SAMPLE.json"
    api = json.loads(api_path.read_text())["orders"]
    for r in api:
        seq += 1
        row = {k: (str(r[k]) if r.get(k) is not None else None)
               for k in ORDER_FIELDS}
        row.update(_source_file=api_path.name, source_month="2026-06",
                   _ingest_seq=seq)
        rows.append(row)
    return rows


def _write_parquet(con, table, dest, partition_by=None):
    dest = Path(dest)
    if dest.exists():
        shutil.rmtree(dest) if dest.is_dir() else dest.unlink()
    dest.parent.mkdir(parents=True, exist_ok=True)
    if partition_by:
        con.execute(
            f"COPY {table} TO '{dest}' (FORMAT PARQUET, "
            f"PARTITION_BY ({partition_by}), OVERWRITE_OR_IGNORE, "
            f"COMPRESSION ZSTD)")
    else:
        con.execute(
            f"COPY {table} TO '{dest}' (FORMAT PARQUET, COMPRESSION ZSTD)")


def ingest_bronze(con, raw_dir=RAW, lake_dir=LAKE):
    rows = read_raw_orders(raw_dir)
    import pyarrow as pa
    cols = {c: [r[c] for r in rows] for c in ORDER_FIELDS}
    cols["_source_file"] = [r["_source_file"] for r in rows]
    cols["source_month"] = [r["source_month"] for r in rows]
    cols["_ingest_seq"] = [r["_ingest_seq"] for r in rows]
    con.register("bronze_orders_arrow", pa.table(cols))
    con.execute("CREATE OR REPLACE TEMP TABLE bronze_orders_src AS"
                " SELECT * FROM bronze_orders_arrow")
    # One partition per source month, written with that month's own
    # schema: Jan-Mar partitions genuinely have NO discount_pct
    # column (it arrives in April). Silver reads them back with
    # union_by_name=true. Rewriting one month partition is also the
    # incremental-load unit: replace the partition, never append.
    bronze_orders = Path(lake_dir) / "bronze" / "orders"
    if bronze_orders.exists():
        shutil.rmtree(bronze_orders)
    for month in MONTHS:
        part = bronze_orders / f"source_month={month}"
        part.mkdir(parents=True, exist_ok=True)
        cols_sql = ", ".join(
            c for c in ORDER_FIELDS
            if month >= "2026-04" or c != "discount_pct")
        con.execute(
            f"COPY (SELECT {cols_sql}, _source_file, _ingest_seq"
            f" FROM bronze_orders_src WHERE source_month = '{month}')"
            f" TO '{part}/data_0.parquet'"
            " (FORMAT PARQUET, COMPRESSION ZSTD)")
    for name in ("customers", "products"):
        con.execute(
            f"CREATE OR REPLACE TEMP TABLE bronze_{name}_src AS "
            f"SELECT * FROM read_csv_auto('{Path(raw_dir)}/{name}_SAMPLE.csv',"
            f" header=true, all_varchar=true)")
        _write_parquet(con, f"bronze_{name}_src",
                       Path(lake_dir) / "bronze" / f"{name}.parquet")
    return len(rows)


def build_silver(con, lake_dir=LAKE, out_dir=OUT):
    lake_dir = Path(lake_dir)
    for name in ("customers", "products"):
        con.execute(
            f"CREATE OR REPLACE TEMP TABLE dim_{name[:-1]}_src AS "
            f"SELECT * FROM read_parquet('{lake_dir}/bronze/{name}.parquet')")
    # typed dimension copies for silver
    con.execute(
        "CREATE OR REPLACE TEMP TABLE silver_customers AS "
        "SELECT * FROM dim_customer_src")
    con.execute(
        "CREATE OR REPLACE TEMP TABLE silver_products AS "
        "SELECT product_id, product_name, category,"
        " CAST(list_price_pkr AS INTEGER) AS list_price_pkr,"
        " CAST(unit_cost_pkr AS INTEGER) AS unit_cost_pkr"
        " FROM dim_product_src")
    sql = (ROOT / "sql" / "00_silver_clean.sql").read_text().replace(
        "{bronze_glob}", f"{lake_dir}/bronze/orders/**/*.parquet")
    con.execute(sql)
    _write_parquet(con, "silver_orders", lake_dir / "silver" / "orders",
                   "order_month")
    _write_parquet(con, "silver_customers",
                   lake_dir / "silver" / "customers.parquet")
    _write_parquet(con, "silver_products",
                   lake_dir / "silver" / "products.parquet")
    if out_dir is not None:
        Path(out_dir).mkdir(parents=True, exist_ok=True)
        con.execute(
            "COPY (SELECT order_line_id, order_id, order_date,"
            " customer_id, product_id, qty, unit_price_pkr, discount_pct,"
            " quarantine_reason, _source_file, source_month"
            " FROM silver_classified WHERE quarantine_reason IS NOT NULL"
            " ORDER BY quarantine_reason, order_line_id)"
            f" TO '{Path(out_dir)}/quarantine_SAMPLE.csv'"
            " (HEADER, DELIMITER ',')")
    return silver_stats(con)


def silver_stats(con):
    q = lambda s: con.execute(s).fetchone()[0]
    reasons = dict(con.execute(
        "SELECT quarantine_reason, COUNT(*) FROM silver_classified"
        " WHERE quarantine_reason IS NOT NULL GROUP BY 1").fetchall())
    # removed duplicates: exact vs conflicting vs the kept row
    dup = con.execute(
        "SELECT CASE WHEN r.order_id=k.order_id"
        " AND r.order_date_t=k.order_date AND r.customer_id=k.customer_id"
        " AND r.product_id=k.product_id AND r.channel=k.channel"
        " AND r.qty_t=k.qty AND r.unit_price_t=k.unit_price_pkr"
        " AND COALESCE(r.discount_t,0)=k.discount_pct"
        " THEN 'exact' ELSE 'conflicting' END, COUNT(*)"
        " FROM silver_ranked r JOIN silver_orders k USING (order_line_id)"
        " WHERE r.rn > 1 GROUP BY 1").fetchall()
    dup = dict(dup)
    return {
        "bronze_rows": q("SELECT COUNT(*) FROM silver_classified"),
        "quarantine_by_reason": reasons,
        "quarantined_rows": sum(reasons.values()),
        "exact_duplicates_removed": dup.get("exact", 0),
        "conflicting_duplicates_removed": dup.get("conflicting", 0),
        "qty_type_drift_repaired": q(
            "SELECT COUNT(*) FROM silver_classified WHERE qty_was_text"
            " AND quarantine_reason IS NULL"),
        "price_type_drift_repaired": q(
            "SELECT COUNT(*) FROM silver_classified WHERE price_was_text"
            " AND quarantine_reason IS NULL"),
        "silver_rows": q("SELECT COUNT(*) FROM silver_orders"),
        "silver_revenue_pkr": float(q(
            "SELECT SUM(line_revenue_pkr) FROM silver_orders")),
        "late_arriving_rows": q(
            "SELECT COUNT(*) FROM silver_orders"
            " WHERE order_month <> source_month"),
        "discount_unknown_rows": q(
            "SELECT COUNT(*) FROM silver_orders WHERE NOT discount_known"),
        "silver_by_month": dict(con.execute(
            "SELECT order_month, COUNT(*) FROM silver_orders"
            " GROUP BY 1 ORDER BY 1").fetchall()),
    }


def build_gold(lake_dir=LAKE, db_path=DB_PATH, out_dir=OUT):
    lake_dir, db_path = Path(lake_dir), Path(db_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    if db_path.exists():
        db_path.unlink()
    con = duckdb.connect(str(db_path))
    sql = (ROOT / "sql" / "01_gold_star.sql").read_text()
    sql = (sql.replace("{silver_glob}",
                       f"{lake_dir}/silver/orders/**/*.parquet")
              .replace("{silver_customers}",
                       f"{lake_dir}/silver/customers.parquet")
              .replace("{silver_products}",
                       f"{lake_dir}/silver/products.parquet"))
    con.execute(sql)
    con.execute((ROOT / "sql" / "02_marts.sql").read_text())
    con.execute((ROOT / "sql" / "03_rfm_cohort.sql").read_text())
    if out_dir is not None:
        Path(out_dir).mkdir(parents=True, exist_ok=True)
        for mart in ("mart_monthly", "mart_category_month",
                     "mart_region_month", "mart_channel_month",
                     "mart_customer_rfm", "mart_cohort_retention"):
            con.execute(
                f"COPY {mart} TO '{Path(out_dir)}/{mart}_SAMPLE.csv'"
                " (HEADER, DELIMITER ',')")
    return con


def pruning_proof(con, lake_dir=LAKE):
    """EXPLAIN ANALYZE one-month filter vs full scan over silver."""
    glob = f"{Path(lake_dir)}/silver/orders/**/*.parquet"
    out = {}
    for label, where in (("one_month", "WHERE order_month = '2026-06'"),
                         ("all_months", "")):
        plan = con.execute(
            "EXPLAIN ANALYZE SELECT SUM(line_revenue_pkr) FROM"
            f" read_parquet('{glob}', hive_partitioning=true) {where}"
        ).fetchone()[1]
        m = re.search(r"Scanning Files:\s*(\d+)/(\d+)", plan)
        if m:
            out[label] = {"files_scanned": int(m.group(1)),
                          "files_total": int(m.group(2))}
        else:  # unfiltered plan reports only Total Files Read
            total = len(list((Path(lake_dir) / "silver" / "orders")
                             .rglob("*.parquet")))
            read = int(re.search(r"Total Files Read:\s*(\d+)", plan).group(1))
            out[label] = {"files_scanned": read, "files_total": total}
    return out


def lake_manifest(lake_dir=LAKE):
    files = []
    for p in sorted(Path(lake_dir).rglob("*.parquet")):
        files.append({
            "path": str(p.relative_to(ROOT)),
            "bytes": p.stat().st_size,
            "sha256": hashlib.sha256(p.read_bytes()).hexdigest()[:16],
        })
    return files


def dir_bytes(path, pattern="*"):
    return sum(p.stat().st_size for p in Path(path).rglob(pattern)
               if p.is_file())


def run_pipeline(raw_dir=RAW, lake_dir=LAKE, db_path=DB_PATH, out_dir=OUT):
    con = duckdb.connect()
    bronze_rows = ingest_bronze(con, raw_dir, lake_dir)
    stats = build_silver(con, lake_dir, out_dir)
    gold = build_gold(lake_dir, db_path, out_dir)
    stats["bronze_rows_ingested"] = bronze_rows
    stats["pruning"] = pruning_proof(gold, lake_dir)
    stats["fact_rows"] = gold.execute(
        "SELECT COUNT(*) FROM fact_order_lines").fetchone()[0]
    stats["gold_revenue_pkr"] = float(gold.execute(
        "SELECT SUM(line_revenue_pkr) FROM fact_order_lines").fetchone()[0])
    stats["gold_margin_pkr"] = float(gold.execute(
        "SELECT SUM(line_margin_pkr) FROM fact_order_lines").fetchone()[0])
    gold.close()
    con.close()
    return stats
