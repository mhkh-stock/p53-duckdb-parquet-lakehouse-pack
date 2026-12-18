"""Honest benchmark: same aggregation, three engines/formats.

Aggregation: revenue by order_month x category over the cleaned
silver order lines (identical rows in every engine).
  A. DuckDB reading partitioned silver Parquet
  B. pandas reading one flat silver CSV (+ products CSV merge)
  C. SQLite table (loaded once; load time reported separately)
Median of 15 timed runs after 2 warm-ups, on this machine.
The SAMPLE is small (~8.7k lines): timings are indicative of shape,
not a promise at production scale. Sizes are exact bytes.
"""
import sqlite3
import statistics
import tempfile
import time
from pathlib import Path

import duckdb
import pandas as pd

from pipeline import LAKE, MONTHS, RAW, ROOT, _q, dir_bytes

REPS = 15


def _median_ms(fn):
    for _ in range(2):
        fn()
    times = []
    for _ in range(REPS):
        t0 = time.perf_counter()
        fn()
        times.append((time.perf_counter() - t0) * 1000)
    return round(statistics.median(times), 2)


def run_benchmark():
    silver_glob = f"{LAKE}/silver/orders/**/*.parquet"
    products_pq = f"{LAKE}/silver/products.parquet"
    latest_month = sorted(
        p.parent.name.split("=", 1)[1]
        for p in (LAKE / "silver" / "orders").rglob("*.parquet"))[-1]
    con = duckdb.connect()

    def duckdb_agg():
        return con.execute(
            "SELECT s.order_month, p.category, SUM(s.line_revenue_pkr)"
            f" FROM read_parquet({_q(silver_glob)}, hive_partitioning=true) s"
            f" JOIN read_parquet({_q(products_pq)}) p USING (product_id)"
            " GROUP BY 1, 2 ORDER BY 1, 2").fetchall()

    def duckdb_one_month():
        return con.execute(
            "SELECT SUM(line_revenue_pkr) FROM"
            f" read_parquet({_q(silver_glob)}, hive_partitioning=true)"
            f" WHERE order_month = '{latest_month}'").fetchall()

    with tempfile.TemporaryDirectory() as td:
        td = Path(td)
        silver_csv = td / "silver_orders.csv"
        con.execute(
            "COPY (SELECT * FROM read_parquet("
            f"{_q(silver_glob)}, hive_partitioning=true))"
            f" TO {_q(silver_csv)} (HEADER, DELIMITER ',')")
        products_csv = td / "products.csv"
        con.execute(f"COPY (SELECT * FROM read_parquet({_q(products_pq)}))"
                    f" TO {_q(products_csv)} (HEADER, DELIMITER ',')")
        silver_csv_bytes = silver_csv.stat().st_size

        def pandas_agg():
            orders = pd.read_csv(silver_csv)
            products = pd.read_csv(products_csv)
            m = orders.merge(products[["product_id", "category"]],
                             on="product_id")
            return (m.groupby(["order_month", "category"])
                     ["line_revenue_pkr"].sum().reset_index())

        def pandas_one_month():
            orders = pd.read_csv(silver_csv)
            return orders.loc[orders["order_month"] == "2026-06",
                              "line_revenue_pkr"].sum()

        # SQLite: load once (timed), then query
        db = td / "bench.db"
        t0 = time.perf_counter()
        orders = pd.read_csv(silver_csv)
        products = pd.read_csv(products_csv)
        sq = sqlite3.connect(db)
        orders.to_sql("orders", sq, index=False)
        products.to_sql("products", sq, index=False)
        sq.commit()
        sqlite_load_ms = round((time.perf_counter() - t0) * 1000, 1)

        def sqlite_agg():
            return sq.execute(
                "SELECT o.order_month, p.category,"
                " SUM(o.line_revenue_pkr) FROM orders o"
                " JOIN products p USING (product_id)"
                " GROUP BY 1, 2 ORDER BY 1, 2").fetchall()

        result = {
            "aggregation": "revenue by order_month x category, silver rows",
            "reps": REPS,
            "duckdb_parquet_ms": _median_ms(duckdb_agg),
            "pandas_csv_ms": _median_ms(pandas_agg),
            "sqlite_ms": _median_ms(sqlite_agg),
            "sqlite_load_ms_once": sqlite_load_ms,
            "one_month_duckdb_parquet_ms": _median_ms(duckdb_one_month),
            "one_month_pandas_csv_ms": _median_ms(pandas_one_month),
            "raw_order_files_bytes": sum(
                (RAW / f"orders_{m}_SAMPLE.csv").stat().st_size
                for m in MONTHS)
                + (RAW / "api_orders_2026-06_SAMPLE.json").stat().st_size,
            "bronze_orders_parquet_bytes": dir_bytes(
                LAKE / "bronze" / "orders", "*.parquet"),
            "silver_orders_parquet_bytes": dir_bytes(
                LAKE / "silver" / "orders", "*.parquet"),
            "silver_flat_csv_bytes": silver_csv_bytes,
        }
        # correctness: all three engines agree on the grand total
        totals = [float(sum(r[2] for r in duckdb_agg())),
                  float(pandas_agg()["line_revenue_pkr"].sum()),
                  float(sum(r[2] for r in sqlite_agg()))]
        result["engine_totals_pkr"] = [round(t, 2) for t in totals]
        sq.close()
    con.close()
    result["raw_to_bronze_ratio"] = round(
        result["raw_order_files_bytes"]
        / result["bronze_orders_parquet_bytes"], 2)
    result["silver_csv_to_parquet_ratio"] = round(
        result["silver_flat_csv_bytes"]
        / result["silver_orders_parquet_bytes"], 2)
    return result


if __name__ == "__main__":
    import json
    print(json.dumps(run_benchmark(), indent=1))
