# Data — P53 (all SAMPLE)

Fictional business: Bahawalpur Home & Kitchen Wholesale. Synthetic
data, seed 53, defects planted on purpose. No real business, person
or order is involved.

## raw/ — as landed, never edited

- `orders_2026-01_SAMPLE.csv` … `orders_2026-06_SAMPLE.csv` —
  monthly order-line drops. Jan–Mar have 8 columns; from April a
  ninth column, `discount_pct`, appears (schema evolution).
- `customers_SAMPLE.csv` (420), `products_SAMPLE.csv` (120).
- `api_orders_2026-06_SAMPLE.json` — June API-style drop: 150 new
  online lines + 50 exact re-drops of June CSV lines.
- `planted_defects_SAMPLE.csv` — ground-truth ledger of every planted
  defect; the pipeline is scored against it in `src/checks.py`.

Planted defects: 60 exact duplicates, 25 conflicting duplicates
(same line id, changed qty, next month's file), 30 null customer ids,
20 null product ids, 35 bad dates, 40 text quantities (`12 pcs`),
40 text prices (`Rs 1,250`), 15 negative quantities, 10 zero prices,
12 discounts of 150%, 25 orphan customers, 25 orphan products,
80 late-arriving May lines inside the June file.

## lake/bronze/ — Parquet as landed

`orders/source_month=YYYY-MM/data_0.parquet`, all values text plus
lineage. Jan–Mar partitions have no `discount_pct` column — that is
the point. `customers.parquet`, `products.parquet` alongside.

## lake/silver/ — Parquet cleaned

`orders/order_month=YYYY-MM/data_0.parquet`, typed and deduplicated,
partitioned by order month. Typed `customers.parquet` /
`products.parquet` alongside. Column definitions:
`docs/data_dictionary.md`.

## processed/ — rebuildable, not shipped

`lakehouse.duckdb` (gold star schema + marts) is rebuilt by
`python3 src/run_all.py` and excluded via `.gitignore`. The Parquet
lake is the data; the DuckDB file is a cache.
