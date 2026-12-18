# P53 — Package Note (Fiverr-ready)

**Gig title:** I will build a DuckDB + Parquet analytics lakehouse from your CSV/API exports — cleaned, deduplicated, dashboard-ready, no warehouse bill

**What the client gets:** their monthly CSVs / API exports turned into
a medallion lake on one machine: bronze Parquet exactly as landed
(partitioned by source month, schema evolution handled), silver
Parquet typed/cleaned/deduplicated with a quarantine list giving one
reason per rejected row (null/orphan keys, bad dates, invalid
numerics — type drift like `"12 pcs"` / `"Rs 1,250"` repaired, not
dropped), gold DuckDB star schema (fact + dimensions) with SQL marts
(monthly, category, region, channel, RFM-lite, cohort retention),
Excel workbook with live-formula dashboard, PDF report, charts, mart
CSVs, and the rerunnable Python + SQL pipeline. Incremental loads
replace one month partition and re-drops are idempotent (proven:
re-dropping a whole file changes nothing). Partition pruning is
proven with `EXPLAIN ANALYZE`, and a benchmark against pandas-CSV and
SQLite is measured on their data, not quoted from a blog.

**Honest note (in the repo, stated plainly):** this is a sample
delivery on synthetic data — Bahawalpur Home & Kitchen Wholesale, a
fictional business, 9,009 raw order lines with defects planted on
purpose (duplicates, null/orphan keys, bad dates, type drift,
late-arriving lines, API re-drop, a discount column that appears in
April) so every rule is scored against known ground truth. The skill
and the method are real, the business is not. The sample proves the
method works: 9,009 → 8,702 clean lines, 172 quarantined with
reasons, 110 exact + 25 conflicting duplicates removed,
PKR 439,537,535 revenue reconciled bronze → silver → gold and
recomputed independently, one-month query scanning 1 of 6 files,
raw order files compressed 4.42× into bronze Parquet. Two more honest
limits, stated in the repo: **DuckDB + plain Parquet is not
Delta/Iceberg** — no ACID transaction log, no built-in time travel,
one writer at a time; the snapshot is a manifest + folder copies,
and the upgrade path is named. And Jan–Mar revenue is gross because
the discount column did not exist yet — flagged in the mart, never
blended silently.

## Tiers (Hashir's band)

| Tier | Price | Delivery | Includes |
|---|---|---|---|
| Basic | $20 | 2 days | One source (up to ~6 monthly files): bronze + silver Parquet, quarantine list with reasons, monthly/category marts as CSV + Excel workbook |
| Standard | $65 | 4 days | Everything in Basic + multi-source ingest (CSV + JSON/API), schema-evolution handling, gold star schema, region/channel/RFM/cohort marts, live-formula dashboard, PDF report + charts, pruning proof + benchmark |
| Premium | $140 | 6 days | Everything in Standard + rerunnable pipeline with incremental partition loads and idempotent re-drops, documented method + data dictionary, snapshot manifest, analysis query pack, and 1 revision round |

**What's NOT included:** cloud warehouse / object-storage hosting or
its bill; Delta/Iceberg table-format migration (quoted separately —
the SQL carries over); streaming/real-time ingestion (this is batch
files/API drops); building the client's BI tool of choice beyond the
Excel dashboard export; inventing values the source never captured
(e.g. discounts before the column existed — flagged, not fabricated).

**Delivery time note:** counts from the day the client shares their
exports (CSV/JSON with whatever columns exist) and confirms the
dedupe policy (latest-ingest-wins by default) and quarantine rules —
not from order placement. If data lives in a system with no export,
that step and its limits are agreed first; no scraping of systems
they do not own.

**Proof this service works:** this repo's SAMPLE — 9,009 raw lines,
172 quarantined (every planted defect detected exactly), 110 exact +
25 conflicting duplicates removed, 80 type-drift rows repaired, 105
late-arriving lines partitioned into their true order month,
8,702 silver lines / PKR 439,537,535 reconciled three ways,
pruning 1-of-6 files proven, benchmark DuckDB-Parquet
14.7 ms vs pandas-CSV 83.21 ms vs
SQLite 10.48 ms on identical rows (median of 15, this
machine, small SAMPLE — indicative, load-dependent), storage
4.42× / 7.03× smaller
than CSV (order lines only, both sides), live Excel dashboard with
the full RFM call list, and a 149-check verification suite
including empty-month, schema-drift, duplicate-re-drop, messy-row,
duplicate-dimension and corrupt-input variants. I review my own
packs against messy variant inputs before delivery; the bugs that
review found here are fixed and regression-checked, not hidden.
