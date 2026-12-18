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
- Parse types explicitly: quantity takes the leading integer
  (`"12 pcs"` → 12), price strips `Rs` and commas (`"Rs 1,250"` →
  1250), dates must be real ISO dates (`2026-02-30` is rejected, not
  guessed). Repairs are counted (`qty_was_text`, `price_was_text`).
- Quarantine, one reason per row, priority: null customer → null
  product → bad date → negative qty → non-positive price → orphan
  customer → orphan product → discount out of range. Quarantined
  rows are exported with their reason; nothing is silently dropped.
- Dedupe by `order_line_id`, latest ingest wins (ingest order:
  monthly CSVs Jan→Jun, JSON API drop last). Removed rows are
  classified exact vs conflicting against the kept row, so a re-drop
  and a correction are never confused.
- `discount_pct` NULL (column did not exist) becomes 0 for arithmetic
  but `discount_known=false` stays on the row, and the monthly mart
  flags gross vs net months. Unknown is flagged, never invented.
- Revenue is exact decimal: `qty × unit_price × (100 − discount) / 100`.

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
filter) and asserted in checks. Predicate pushdown inside a file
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
pruning effect. Sizes are exact bytes. Small SAMPLE: timings show
shape, not an SLA; all three engines must return the identical total
or checks fail.

## Verification

`src/checks.py` recomputes headlines in plain Python from raw files
(no DuckDB, no pipeline code), scores detection against the planted
ledger, reconciles bronze → silver → gold, and runs variant inputs
in temp lakes: full rebuild, whole-file re-drop, empty month,
unknown-column drift. Deep-review note from the build: emptying the
February file still leaves 5 February silver rows — the conflicting
copies of February lines that arrived inside the March file. That is
correct latest-ingest behaviour, and the check now asserts exactly
those 5 instead of assuming zero.
