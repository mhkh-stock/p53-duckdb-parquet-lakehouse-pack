# Method — P53 DuckDB + Parquet lakehouse (SAMPLE)

## Layers

1. **Raw** (`data/raw/`) — files exactly as they land: monthly order
   CSVs, dimension CSVs, one JSON API drop. Never edited by hand.
2. **Bronze** (`data/lake/bronze/`) — Parquet, every value as text,
   plus lineage (`_source_file`, `_ingest_seq`) and hive partition
   `source_month`. Each partition is written with that month's own
   schema: Jan–Mar have no `discount_pct` column because the source
   did not send one. Bronze is the audit trail: any silver number can
   be traced to a landed row.
3. **Silver** (`data/lake/silver/`) — typed, cleaned, deduplicated,
   partitioned by `order_month` (the business month, not the arrival
   month). Built by `sql/00_silver_clean.sql`.
4. **Gold** (DuckDB database, rebuildable, not shipped) — star schema
   + marts built by `sql/01_gold_star.sql`, `02_marts.sql`,
   `03_rfm_cohort.sql`. Mart CSVs and the Excel dashboard are exports
   of gold, never hand-maintained.

## Cleaning rules (silver)

- Read bronze with `union_by_name=true`: a column missing from older
  partitions reads as NULL. This is the schema-evolution mechanism;
  no partition is ever rewritten to add a column.
- Parse types explicitly, and never silently round, truncate or
  guess: quantity is whole units (`"12 pcs"`, `"1,200"`, `"12.0"`
  repair; a fractional `"12.5"` is quarantined `invalid_qty`, not
  truncated to 12); price is exact decimal rupees (`"Rs 1,250"`,
  `"Rs. 1,250.50"`, `"PKR 500"` repair exactly; other text or more
  than 2 decimal places is `invalid_price`); discount is a decimal
  percent (`"10%"`, `"10.5"` valid; `"abc"` is `invalid_discount`
  and must never masquerade as the legitimate Jan–Mar "discount
  unknown"). Dates: ISO date, ISO datetime, a timestamp with a UTC
  offset converted to the Asia/Karachi business date, or
  DD/MM/YYYY; impossible dates (`2026-02-30`) are rejected.
  Repairs are counted (`qty_was_text`, `price_was_text`). Keys are
  trimmed and channel is trimmed/lower-cased, so `" C0001 "` and
  `" Online "` join and group correctly instead of orphaning or
  splitting a mart.
- Quarantine, one reason per row, priority: null order-line/order/
  customer/product/channel key → bad date → invalid qty/price →
  non-positive qty/price → orphan customer → orphan product →
  invalid/out-of-range discount. Blank `order_line_id` rows are
  quarantined, never collapsed into one dedupe group. Quarantined
  rows are exported with their reason; nothing is silently dropped.
- Inputs are validated before anything is written: the six monthly
  files, dimension CSVs and JSON drop must exist with their
  required columns (extra columns are ignored — schema drift;
  a renamed/missing column, a corrupt JSON drop, or an unexpected
  extra month file stops the run with a named error instead of
  quarantining a whole month under a wrong reason or silently
  ignoring a file). Headers may carry a UTF-8 BOM or stray spaces
  (Excel-saved CSVs), and Windows-1252 text is read correctly.
  Dimension keys must be unique: exact duplicate dimension rows are
  removed and counted, conflicting rows for one key stop the run —
  a duplicated dimension key would otherwise multiply gold revenue
  through the join while silver still looked right. Non-numeric or
  negative product prices/costs also stop the run by name. If no
  valid order lines survive silver, the run refuses to build an
  empty gold layer of zeros.
- Dedupe by `order_line_id`, latest ingest wins (ingest order:
  monthly CSVs Jan→Jun, JSON API drop last). Removed rows are
  classified exact vs conflicting against the kept row, so a re-drop
  and a correction are never confused.
- `discount_pct` NULL (column did not exist) becomes 0 for arithmetic
  but `discount_known=false` stays on the row, and the monthly mart
  flags gross vs net months. Unknown is flagged, never invented.
- Revenue is exact decimal (`DECIMAL(18,2)`, per-line cap ~PKR 1e16):
  `qty × unit_price × (100 − discount) / 100`. Money is never
  integer-truncated and a bulk line (100,000 × PKR 100,000) cannot
  overflow the way integer multiplication did.

## Incremental load & idempotency

The unit of load is one month partition: replace
`source_month=YYYY-MM`, rebuild silver/gold. Because dedupe is by
`order_line_id` with latest-ingest-wins, re-dropping a file (or the
whole June CSV, as the checks do) leaves silver row counts and
revenue unchanged. Late-arriving lines are partitioned by order
month, so a May line arriving in June corrects May, not June.

## Partition pruning

Silver is hive-partitioned by `order_month`. A one-month filter lets
DuckDB skip the other partitions entirely — proven in the summary
JSON from `EXPLAIN ANALYZE` (`Scanning Files: 1/6` with a file
filter) and asserted in checks. The proof uses the latest partition
actually present, so an empty final month reports 1-of-5 honestly
instead of a hard-coded month scanning 0 files. Late-arriving
(order month before file month) and future-dated lines are counted
separately in the summary. Predicate pushdown inside a file
(row-group statistics) comes from Parquet itself.

## Snapshot / time travel — honest scope

Plain Parquet + DuckDB has no transaction log: no ACID, no
`VERSION AS OF`, no concurrent writers. The snapshot here is a
manifest (`lakehouse_summary.json`: every lake file with bytes and a
SHA-256 prefix, plus row counts) — with a folder copy it restores a
known state manually. If a client needs real time travel or
multi-writer safety, the upgrade is Iceberg/Delta on object storage;
the silver/gold SQL is written to carry over.

## Benchmark method

`src/benchmark.py`: identical cleaned rows in three engines, same
aggregation (revenue by month × category), median of 15 runs after
2 warm-ups. DuckDB reads partitioned silver Parquet; pandas reads one
flat silver CSV and merges products; SQLite queries a table loaded
once (load time reported separately). A one-month variant shows the
pruning effect. Sizes are exact bytes, order lines only on both
sides of both ratios (dimension files/partitions excluded — an
earlier version mixed them in and I corrected the accounting).
Small SAMPLE: timings show shape, not an SLA, and move with machine
load; all three engines must return the identical total or checks
fail.

## Verification

`src/checks.py` (149 checks) recomputes headlines in plain Python
from raw files (no DuckDB, no pipeline code), scores detection
against the planted ledger, reconciles bronze → silver → gold, and
runs variant inputs in temp lakes: full rebuild, whole-file
re-drop, empty month, unknown-column drift, crafted messy rows
(blank keys, fractional/text numerics, timezone-crossing dates, a
PKR 10-billion line), BOM headers, duplicate and conflicting
dimension rows, renamed/missing/corrupt/extra inputs, an empty
final month, an apostrophe in the lake path, 30k extra lines, a
corrupt silver Parquet healing on rerun, and RFM determinism
across rebuilds (quintile ties are broken by the other RFM
measures, then customer_id — without that, segment counts changed
between identical rebuilds). Deep-review note from the build:
emptying the February file still leaves 5 February silver rows —
the conflicting copies of February lines that arrived inside the
March file. That is correct latest-ingest behaviour, and the check
asserts exactly those 5 instead of assuming zero.
