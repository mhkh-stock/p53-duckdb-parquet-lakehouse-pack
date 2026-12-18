"""P53 lakehouse pipeline: raw files -> bronze Parquet -> silver
Parquet -> gold DuckDB star schema + marts -> CSV exports.

Real DuckDB + real Parquet (hive-partitioned by month). Bronze keeps
every value as text exactly as it landed, plus lineage columns.
Silver is typed/cleaned/deduplicated with a quarantine list.
Gold is SQL (sql/*.sql) executed by DuckDB. The .duckdb file is a
rebuildable cache and is never shipped; the Parquet lake is the data.

Input contract (validated before anything is written, so a bad drop
never half-overwrites a good lake):
  - the six monthly order CSVs, customers/products CSVs and the June
    JSON API drop named in MONTHS / read_raw_orders must exist;
  - required columns must be present (extra columns are ignored:
    schema drift), headers may carry a UTF-8 BOM or stray spaces;
  - dimension keys must be unique after exact-duplicate removal and
    product prices/costs must be valid non-negative decimals, or the
    run stops with a named error instead of silently multiplying
    revenue through a duplicated dimension join.
"""
import csv
import hashlib
import io
import json
import re
import shutil
from decimal import Decimal, InvalidOperation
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
# discount_pct only exists from the April drop (schema evolution), so
# it is the one order column that is not required in every file.
REQUIRED_ORDER_FIELDS = [f for f in ORDER_FIELDS if f != "discount_pct"]
CUSTOMER_FIELDS = ["customer_id", "customer_name", "segment", "city",
                   "region", "signup_month"]
PRODUCT_FIELDS = ["product_id", "product_name", "category",
                  "list_price_pkr", "unit_cost_pkr"]


def _q(path):
    """SQL string literal for a path (apostrophes in folder names)."""
    return "'" + str(path).replace("'", "''") + "'"


def _read_text(path):
    """Read a raw drop as text: UTF-8 (BOM tolerated), with a
    Windows-1252 fallback for Excel-saved CSVs. Never mojibake."""
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(
            f"missing raw input {path} -- this pack expects the six "
            f"monthly order CSVs, customers/products CSVs and the June "
            f"JSON API drop in {path.parent}")
    data = path.read_bytes()
    try:
        return data.decode("utf-8-sig")
    except UnicodeDecodeError:
        return data.decode("cp1252")


def _read_csv_rows(path, required_fields):
    """CSV rows as dicts with cleaned headers, schema validated."""
    text = _read_text(path)
    reader = csv.reader(io.StringIO(text))
    try:
        header = [h.strip().lstrip("\ufeff") for h in next(reader)]
    except StopIteration:
        raise ValueError(f"{Path(path).name}: file is empty, "
                         f"expected a header row") from None
    if len(set(header)) != len(header):
        raise ValueError(f"{Path(path).name}: duplicate column names "
                         f"in header {header}")
    missing = [f for f in required_fields if f not in header]
    if missing:
        raise ValueError(
            f"{Path(path).name}: missing required column(s) {missing}; "
            f"header found: {header}. A renamed column stops the run "
            f"here instead of quarantining every row under a wrong "
            f"reason.")
    rows = []
    for lineno, cells in enumerate(reader, start=2):
        if not cells or all(c.strip() == "" for c in cells):
            continue  # blank spacer line, not a data row
        if len(cells) > len(header):
            extra = cells[len(header):]
            if any(c.strip() for c in extra):
                raise ValueError(
                    f"{Path(path).name} line {lineno}: {len(cells)} "
                    f"fields for a {len(header)}-column header -- "
                    f"corrupt row, fix the drop and rerun")
            cells = cells[:len(header)]
        cells = cells + [""] * (len(header) - len(cells))
        rows.append(dict(zip(header, cells)))
    return rows


def read_raw_orders(raw_dir=RAW):
    """All order lines as text + lineage, in ingest order.

    Ingest order is the dedupe tie-breaker: monthly CSVs Jan->Jun,
    then the JSON API drop last (it re-drops June lines).
    """
    raw_dir = Path(raw_dir)
    expected = {f"orders_{m}_SAMPLE.csv" for m in MONTHS}
    unexpected = sorted(p.name for p in raw_dir.glob("orders_*_SAMPLE.csv")
                        if p.name not in expected)
    if unexpected:
        raise ValueError(
            f"unexpected order file(s) {unexpected} in {raw_dir}: this "
            f"pack covers {MONTHS[0]}..{MONTHS[-1]}; an extra month "
            f"file would otherwise be silently ignored -- extend "
            f"MONTHS in src/pipeline.py to include it")
    rows, seq = [], 0
    for month in MONTHS:
        path = raw_dir / f"orders_{month}_SAMPLE.csv"
        for r in _read_csv_rows(path, REQUIRED_ORDER_FIELDS):
            seq += 1
            row = {k: (r.get(k) if r.get(k) not in ("", None) else None)
                   for k in ORDER_FIELDS}
            # blank keys must stay visible as NULL so silver can
            # quarantine them with a reason. Keep '' -> None uniformly.
            row.update(_source_file=path.name, source_month=month,
                       _ingest_seq=seq)
            rows.append(row)
    api_path = raw_dir / "api_orders_2026-06_SAMPLE.json"
    try:
        api_doc = json.loads(_read_text(api_path))
    except json.JSONDecodeError as exc:
        raise ValueError(f"{api_path.name}: not valid JSON ({exc}); "
                         f"fix the API drop and rerun") from None
    api = api_doc.get("orders") if isinstance(api_doc, dict) else None
    if not isinstance(api, list) or not all(isinstance(r, dict)
                                            for r in api):
        raise ValueError(f"{api_path.name}: expected a JSON object with "
                         f"an 'orders' list of order-line objects")
    for r in api:
        seq += 1
        row = {}
        for k in ORDER_FIELDS:
            v = r.get(k)
            if v is None or isinstance(v, bool) or \
                    isinstance(v, (list, dict)):
                row[k] = None if v is None else str(v)
            else:
                row[k] = str(v)
        row.update(_source_file=api_path.name, source_month="2026-06",
                   _ingest_seq=seq)
        rows.append(row)
    return rows


def read_dimensions(raw_dir=RAW):
    """Customers/products validated: exact duplicate rows removed
    (a re-dropped dimension file is harmless), conflicting rows for
    the same key stop the run -- a duplicated dimension key would
    otherwise multiply gold revenue through the join."""
    raw_dir = Path(raw_dir)
    dims, removed = {}, {}
    for name, fields, key in (("customers", CUSTOMER_FIELDS,
                               "customer_id"),
                              ("products", PRODUCT_FIELDS,
                               "product_id")):
        path = raw_dir / f"{name}_SAMPLE.csv"
        seen, kept, dupes = {}, [], 0
        for r in _read_csv_rows(path, fields):
            row = {f: (r.get(f).strip()
                       if isinstance(r.get(f), str) else r.get(f))
                   for f in fields}
            if not row[key]:
                raise ValueError(f"{path.name}: blank {key} in "
                                 f"dimension row {row}")
            if row[key] in seen:
                if seen[row[key]] == row:
                    dupes += 1
                    continue
                raise ValueError(
                    f"{path.name}: conflicting duplicate {key} "
                    f"{row[key]!r} -- dimension keys must be unique; "
                    f"keeping both would multiply revenue in gold")
            seen[row[key]] = row
            kept.append(row)
        if name == "products":
            for row in kept:
                for col in ("list_price_pkr", "unit_cost_pkr"):
                    try:
                        val = Decimal(str(row[col]).replace(",", ""))
                    except InvalidOperation:
                        raise ValueError(
                            f"{path.name}: {row['product_id']} has "
                            f"non-numeric {col} {row[col]!r}") from None
                    if val < 0:
                        raise ValueError(
                            f"{path.name}: {row['product_id']} has "
                            f"negative {col} {row[col]!r} -- margin "
                            f"would be silently inflated")
        dims[name], removed[name] = kept, dupes
    return dims, removed


def _write_parquet(con, table, dest, partition_by=None):
    dest = Path(dest)
    if dest.exists():
        shutil.rmtree(dest) if dest.is_dir() else dest.unlink()
    dest.parent.mkdir(parents=True, exist_ok=True)
    if partition_by:
        con.execute(
            f"COPY {table} TO {_q(dest)} (FORMAT PARQUET, "
            f"PARTITION_BY ({partition_by}), OVERWRITE_OR_IGNORE, "
            f"COMPRESSION ZSTD)")
    else:
        con.execute(
            f"COPY {table} TO {_q(dest)} "
            f"(FORMAT PARQUET, COMPRESSION ZSTD)")


def ingest_bronze(con, raw_dir=RAW, lake_dir=LAKE):
    rows = read_raw_orders(raw_dir)
    dims, dim_dupes = read_dimensions(raw_dir)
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
            f" TO {_q(str(part) + '/data_0.parquet')}"
            " (FORMAT PARQUET, COMPRESSION ZSTD)")
    for name, fields in (("customers", CUSTOMER_FIELDS),
                         ("products", PRODUCT_FIELDS)):
        table = pa.table({f: [r[f] for r in dims[name]]
                          for f in fields})
        con.register(f"bronze_{name}_arrow", table)
        con.execute(f"CREATE OR REPLACE TEMP TABLE bronze_{name}_src AS"
                    f" SELECT * FROM bronze_{name}_arrow")
        _write_parquet(con, f"bronze_{name}_src",
                       Path(lake_dir) / "bronze" / f"{name}.parquet")
    return len(rows), dim_dupes


def build_silver(con, lake_dir=LAKE, out_dir=OUT):
    lake_dir = Path(lake_dir)
    for name in ("customers", "products"):
        con.execute(
            f"CREATE OR REPLACE TEMP TABLE dim_{name[:-1]}_src AS "
            f"SELECT * FROM read_parquet("
            f"{_q(lake_dir / 'bronze' / (name + '.parquet'))})")
    # typed dimension copies for silver (explicit columns, decimals
    # for money -- a fractional price is kept exact, never rounded)
    con.execute(
        "CREATE OR REPLACE TEMP TABLE silver_customers AS "
        "SELECT customer_id, customer_name, segment, city, region,"
        " signup_month FROM dim_customer_src")
    con.execute(
        "CREATE OR REPLACE TEMP TABLE silver_products AS "
        "SELECT product_id, product_name, category,"
        " CAST(replace(list_price_pkr, ',', '') AS DECIMAL(18, 2))"
        "   AS list_price_pkr,"
        " CAST(replace(unit_cost_pkr, ',', '') AS DECIMAL(18, 2))"
        "   AS unit_cost_pkr"
        " FROM dim_product_src")
    sql = (ROOT / "sql" / "00_silver_clean.sql").read_text().replace(
        "{bronze_glob}", f"{lake_dir}/bronze/orders/**/*.parquet"
        .replace("'", "''"))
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
            f" TO {_q(Path(out_dir) / 'quarantine_SAMPLE.csv')}"
            " (HEADER, DELIMITER ',')")
    stats = silver_stats(con)
    if stats["silver_rows"] == 0:
        raise ValueError(
            "no valid order lines survived silver cleaning "
            f"({stats['bronze_rows']} bronze rows, "
            f"{stats['quarantined_rows']} quarantined -- see the "
            "quarantine list). Refusing to build an empty gold layer "
            "that would look like a real delivery of zeros.")
    return stats


def silver_stats(con):
    q = lambda s: con.execute(s).fetchone()[0]
    reasons = dict(con.execute(
        "SELECT quarantine_reason, COUNT(*) FROM silver_classified"
        " WHERE quarantine_reason IS NOT NULL GROUP BY 1").fetchall())
    # removed duplicates: exact vs conflicting vs the kept row.
    # IS NOT DISTINCT FROM so NULLs compare equal, and a discount
    # that changed from unknown to known counts as conflicting
    # (the information changed even if the rupees did not).
    dup = con.execute(
        "SELECT CASE WHEN r.order_id IS NOT DISTINCT FROM k.order_id"
        " AND r.order_date_t IS NOT DISTINCT FROM k.order_date"
        " AND r.customer_id_t IS NOT DISTINCT FROM k.customer_id"
        " AND r.product_id_t IS NOT DISTINCT FROM k.product_id"
        " AND r.channel_t IS NOT DISTINCT FROM k.channel"
        " AND r.qty_t IS NOT DISTINCT FROM k.qty"
        " AND r.unit_price_t IS NOT DISTINCT FROM k.unit_price_pkr"
        " AND r.discount_t IS NOT DISTINCT FROM"
        "     (CASE WHEN k.discount_known THEN k.discount_pct END)"
        " THEN 'exact' ELSE 'conflicting' END, COUNT(*) "
        " FROM silver_ranked r JOIN silver_orders k"
        "   ON r.order_line_id_t = k.order_line_id"
        " WHERE r.rn > 1 GROUP BY 1").fetchall()
    dup = dict(dup)
    revenue = q("SELECT SUM(line_revenue_pkr) FROM silver_orders")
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
        "silver_revenue_pkr": float(revenue) if revenue is not None
                              else 0.0,
        # late = order month before the file month it arrived in;
        # future-dated lines are counted separately, never blended
        "late_arriving_rows": q(
            "SELECT COUNT(*) FROM silver_orders"
            " WHERE order_month < source_month"),
        "future_dated_rows": q(
            "SELECT COUNT(*) FROM silver_orders"
            " WHERE order_month > source_month"),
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
    esc = lambda p: str(p).replace("'", "''")
    sql = (ROOT / "sql" / "01_gold_star.sql").read_text()
    sql = (sql.replace("{silver_glob}",
                       esc(f"{lake_dir}/silver/orders/**/*.parquet"))
              .replace("{silver_customers}",
                       esc(lake_dir / "silver" / "customers.parquet"))
              .replace("{silver_products}",
                       esc(lake_dir / "silver" / "products.parquet")))
    con.execute(sql)
    con.execute((ROOT / "sql" / "02_marts.sql").read_text())
    con.execute((ROOT / "sql" / "03_rfm_cohort.sql").read_text())
    if out_dir is not None:
        Path(out_dir).mkdir(parents=True, exist_ok=True)
        for mart in ("mart_monthly", "mart_category_month",
                     "mart_region_month", "mart_channel_month",
                     "mart_customer_rfm", "mart_cohort_retention"):
            con.execute(
                f"COPY {mart} TO "
                f"{_q(Path(out_dir) / (mart + '_SAMPLE.csv'))}"
                " (HEADER, DELIMITER ',')")
    return con


def pruning_proof(con, lake_dir=LAKE):
    """EXPLAIN ANALYZE one-month filter vs full scan over silver.
    The one month is the latest silver partition actually present,
    so an empty final month reports honestly instead of 0-of-N."""
    lake_dir = Path(lake_dir)
    parts = sorted(p.parent.name.split("=", 1)[1]
                   for p in (lake_dir / "silver" / "orders")
                   .rglob("*.parquet"))
    if not parts:
        return {"one_month": {"files_scanned": 0, "files_total": 0},
                "all_months": {"files_scanned": 0, "files_total": 0}}
    glob = f"{lake_dir}/silver/orders/**/*.parquet"
    out = {}
    for label, where in (("one_month",
                          f"WHERE order_month = '{parts[-1]}'"),
                         ("all_months", "")):
        plan = con.execute(
            "EXPLAIN ANALYZE SELECT SUM(line_revenue_pkr) FROM"
            f" read_parquet({_q(glob)}, hive_partitioning=true) {where}"
        ).fetchone()[1]
        m = re.search(r"Scanning Files:\s*(\d+)/(\d+)", plan)
        if m:
            out[label] = {"files_scanned": int(m.group(1)),
                          "files_total": int(m.group(2))}
        else:  # unfiltered plan reports only Total Files Read
            read = int(re.search(r"Total Files Read:\s*(\d+)",
                                 plan).group(1))
            out[label] = {"files_scanned": read,
                          "files_total": len(parts)}
    return out


def lake_manifest(lake_dir=LAKE):
    files = []
    for p in sorted(Path(lake_dir).rglob("*.parquet")):
        try:
            rel = str(p.relative_to(ROOT))
        except ValueError:
            rel = str(p)
        files.append({
            "path": rel,
            "bytes": p.stat().st_size,
            "sha256": hashlib.sha256(p.read_bytes()).hexdigest()[:16],
        })
    return files


def dir_bytes(path, pattern="*"):
    return sum(p.stat().st_size for p in Path(path).rglob(pattern)
               if p.is_file())


def run_pipeline(raw_dir=RAW, lake_dir=LAKE, db_path=DB_PATH, out_dir=OUT):
    con = duckdb.connect()
    bronze_rows, dim_dupes = ingest_bronze(con, raw_dir, lake_dir)
    stats = build_silver(con, lake_dir, out_dir)
    gold = build_gold(lake_dir, db_path, out_dir)
    stats["bronze_rows_ingested"] = bronze_rows
    stats["dimension_duplicates_removed"] = dim_dupes
    stats["pruning"] = pruning_proof(gold, lake_dir)
    stats["fact_rows"] = gold.execute(
        "SELECT COUNT(*) FROM fact_order_lines").fetchone()[0]
    for key, col in (("gold_revenue_pkr", "line_revenue_pkr"),
                     ("gold_margin_pkr", "line_margin_pkr")):
        val = gold.execute(
            f"SELECT SUM({col}) FROM fact_order_lines").fetchone()[0]
        stats[key] = float(val) if val is not None else 0.0
    gold.close()
    con.close()
    return stats
