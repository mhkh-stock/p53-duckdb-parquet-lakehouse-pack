# P53 — DuckDB + Parquet Analytics Lakehouse Pack: fast analytics without a warehouse bill

**Client (SAMPLE):** Bahawalpur Home & Kitchen Wholesale — fictional
Pakistani wholesale distributor · **Data:** Jan–Jun 2026 monthly order
CSVs + customers/products CSVs + a June JSON API drop ·
**Status: SAMPLE delivery on DEMO data**
**Tools:** Python · DuckDB (real SQL over real Parquet) · PyArrow ·
Excel live formulas · reportlab · matplotlib
**Deliverable:** partitioned Parquet lake (bronze + silver) +
`outputs/lakehouse_workbook_SAMPLE.xlsx` (live-formula dashboard over
gold marts) + `outputs/lakehouse_report_SAMPLE.pdf` + 4 charts +
6 mart CSVs + quarantine CSV + summary JSON + rerunnable pipeline

> ⚠️ **What this is and is not.** Bahawalpur Home & Kitchen Wholesale
> is a fictional business and the 9,009 raw order lines are synthetic
> (seed 53), generated with defects planted on purpose — exact and
> conflicting duplicates, null/orphan keys, bad dates, text-typed
> numbers, negative quantities, an out-of-range discount, late-arriving
> lines and an API re-drop — so every pipeline rule is scored against
> known ground truth (`data/raw/planted_defects_SAMPLE.csv`). No real
> business or person is involved, and this is never claimed as real
> client work. The method — files/API → Parquet → DuckDB SQL marts →
> dashboard export — is the product.
>
> ⚠️ **DuckDB + plain Parquet is not Delta Lake or Iceberg.** There is
> no ACID transaction log and no built-in time travel. This pack's
> snapshot is a manifest (file list, sizes, SHA-256 prefixes, row
> counts in `outputs/lakehouse_summary.json`) plus folder copies —
> enough to audit and restore manually, not a table format. One
> writer at a time. Stated plainly because a client deserves to know
> exactly what they are buying.

I built this pack the way I would deliver it to a paying client:
every headline number below is recomputed a second way in plain
Python from the raw files, and the verification suite
(`src/checks.py`, 149 checks) also throws messy variant inputs at
the pipeline — blank keys, fractional quantities, text discounts,
timezone-crossing timestamps, duplicate dimension rows, a BOM
header, an empty month — because that is what real exports look
like. Where I found a bug in my own pipeline during that review, I
fixed it and added a regression check; the method notes in
`docs/method.md` say exactly what the rules are.

## Business question it answers

> "Our orders land as monthly CSVs and an API export. A cloud
> warehouse quote scared us. Can we get fast, trustworthy analytics
> from files on one machine — and prove the numbers are right?"

Answer: yes, with a medallion lake on Parquet and DuckDB as the query
engine. Bronze keeps every row exactly as it landed (partitioned by
source month, each partition with that month's own schema). Silver is
typed, cleaned and deduplicated with a quarantine list — nothing
vanishes silently. Gold is a star schema (`fact_order_lines`,
`dim_customer`, `dim_product`, `dim_date`) plus dashboard marts,
built by SQL files in `sql/` that DuckDB actually executes. In this
SAMPLE: **9,009 raw lines → 172 quarantined + 110 exact duplicates +
25 conflicting duplicates removed → 8,702 silver lines,
PKR 439,537,535 revenue, PKR 147,040,994 margin**, reconciled
bronze → silver → gold and recomputed a second way in plain Python.

## Findings (computed from the SAMPLE data)

- **3.4% of raw lines were quarantined or duplicate-removed
  (307 of 9,009), and every defect is accounted for.** Quarantined with one reason each: 35 bad dates, 30 null
  customer ids, 25 orphan customers, 25 orphan products, 20 null
  product ids, 15 negative quantities, 12 discounts of 150%, 10 zero
  prices = 172 rows in `outputs/quarantine_SAMPLE.csv`. Another 80
  rows had type drift that was *repaired*, not dropped: 40 quantities
  stored as text (`"12 pcs"`) and 40 prices as `"Rs 1,250"`.
- **Duplicates came from re-drops, exactly like real life.** 60 exact
  duplicates inside the monthly files plus 50 June lines re-dropped
  by the JSON API = 110 removed. 25 conflicting duplicates (same
  `order_line_id`, quantity changed, arriving in the next month's
  file) were resolved latest-ingest-wins. Re-dropping the whole June
  file changes silver by zero rows and zero rupees (checked).
- **Schema evolution is real in the lake, not simulated.** Jan–Mar
  bronze partitions genuinely have no `discount_pct` column; it
  appears in April. Silver reads all partitions with
  `union_by_name=true`, so Jan–Mar discount is NULL → flagged
  `discount_known=false` (3,823 lines) and Jan–Mar revenue is
  reported as **gross**, Apr–Jun as **net**. The monthly mart carries
  the flag instead of hiding the break.
- **Late data lands in the right month.** 105 kept lines arrived in a
  later file than their order month (80 planted May lines inside the
  June file + 25 conflicting-duplicate winners). Silver partitions by
  *order* month, so May history is correct even though the file
  arrived in June.
- **The business story in the marts:** revenue grows PKR 69.2M (Jan)
  → 89.7M (Jun), +29.6%, while average order value falls
  PKR 133,604 → 108,980 as the online channel share rises
  13.4% → 23.0% of revenue (the June API drop is online orders).
  Small Appliances is ~55% of revenue every month. Khyber Pakhtunkhwa
  is the top region. RFM-lite finds 85 Champion customers worth
  PKR 124.2M (28% of revenue) and 79 At-risk customers worth
  PKR 98.5M — the call list a manager actually wants. (Quintile
  ties are broken deterministically; without that, segment counts
  changed between identical rebuilds — I caught that in review and
  the checks now rebuild the RFM mart twice and compare it.)
- **Partition pruning, proven not claimed:** a one-month query over
  silver scans **1 of 6 files** (`EXPLAIN ANALYZE`:
  `Scanning Files: 1/6`, file filter on `order_month`); the unfiltered
  query reads 6 of 6. Checks assert both numbers every run.
- **Benchmark, measured on this machine** (same aggregation — revenue
  by month × category over the identical 8,702 cleaned rows, median
  of 15 runs): DuckDB on partitioned Parquet **14.7 ms**,
  pandas on a flat CSV **83.21 ms**, SQLite table
  **10.48 ms** after a one-time 103.3 ms load.
  One-month query: DuckDB **3.65 ms** vs pandas
  reading the whole CSV **61.23 ms**. Storage, order
  lines only on both sides: 554,999 raw bytes →
  125,460 bytes bronze Parquet
  (**4.42× smaller**); silver
  154,358 bytes vs
  1,085,864 as flat CSV
  (**7.03× smaller**). All three engines
  return the identical total. At this small scale the timings are
  indicative and move with machine load (on this run a pre-loaded
  SQLite table edged out DuckDB on the full aggregation, while the
  one-month pruned query was ~17× faster than pandas reading the
  whole CSV); storage and pruning are the effects that grow with
  data. Rerunning reproduces the method, not the exact milliseconds.

## Architecture

```text
monthly CSVs ─┐
customers/    ├─► bronze Parquet ─► silver Parquet ─► gold DuckDB ─► marts
products CSVs │   (as landed,       (typed, deduped,   star schema    ├─► Excel dashboard (live formulas)
JSON API drop ┘    by source month)  quarantine list,   + SQL marts    ├─► mart CSVs / PDF / charts
                                     by order month)                   └─► summary JSON + snapshot manifest
```

Incremental load = replace one month partition, never append;
dedupe by `order_line_id` (latest ingest wins) makes re-drops
idempotent. The `.duckdb` file is a rebuildable cache and is not
shipped; the Parquet lake is the data.

## What is inside

- `data/raw/` — 6 monthly order CSVs, customers/products CSVs, June
  JSON API drop, `planted_defects_SAMPLE.csv` ground-truth ledger.
- `data/lake/bronze/` — Parquet partitioned `source_month=YYYY-MM`
  (Jan–Mar without `discount_pct`) + dimension Parquet.
- `data/lake/silver/` — cleaned orders partitioned
  `order_month=YYYY-MM` + typed dimensions.
- `sql/` — `00_silver_clean.sql` (typing, quarantine, dedupe),
  `01_gold_star.sql`, `02_marts.sql`, `03_rfm_cohort.sql`,
  `04_analysis_queries.sql` (9 client questions). The pipeline
  executes these files; they are not decoration.
- `outputs/` — workbook (9 sheets, live-formula dashboard), PDF
  report, 4 charts, 6 mart CSVs, quarantine CSV,
  `lakehouse_summary.json` (counts, benchmark, pruning proof, lake
  manifest with hashes).
- `src/` — generate_data, pipeline, benchmark, build_charts,
  build_workbook, build_report, checks, run_all.
- `DOCUMENTATION.md`, `docs/method.md`,
  `docs/data_dictionary.md`, `data/README.md`.

## How to rerun

```bash
pip install -r requirements.txt
python3 src/run_all.py                  # rebuild SAMPLE + all checks
python3 src/run_all.py --skip-generate  # client mode: pipeline on the
                                        # raw files already in data/raw
```

`src/checks.py` (149 checks in my workspace; 148 in a clean
clone, where one canonical-LICENSE comparison is skipped)
recomputes every headline number a
second way in plain Python from the raw files, scores defect
detection against the planted ledger, reconciles bronze → silver →
gold, verifies partition schemas and pruning, mart/RFM/cohort
aggregates (including RFM determinism across rebuilds), benchmark
totals, ratios and byte counts, workbook formulas, and variant
inputs: full rebuild idempotency, whole-file duplicate re-drop, an
empty month, unknown-column schema drift, crafted messy rows
(blank keys, fractional/text numerics, timezone dates, a
PKR 10-billion line), BOM headers, duplicate/conflicting dimension
rows, renamed/missing/corrupt inputs, an empty final month, an
apostrophe in the lake path, 30k extra lines, and a corrupt silver
Parquet file healing on rerun.

## Honest limits

- Synthetic SAMPLE; planted-defect rates are chosen, not measured
  from a real distributor. Revenue scale is wholesale-plausible, not
  a market claim.
- No ACID, no time travel, no concurrent writers (see the warning at
  the top). If a client needs those, the honest upgrade is
  Iceberg/Delta on object storage — the silver/gold SQL carries over.
- Jan–Mar discount is unknown and stays unknown; gross vs net is
  flagged, never blended silently.
- Latest-ingest-wins is a stated dedupe policy. A client whose
  corrections arrive differently gets the policy changed and the
  checks re-pointed — the ledger makes the effect measurable.
- Benchmark is one machine, small data, warm cache. It proves shape
  (pruning + compression), not a production SLA.
