# Documentation — P53 DuckDB + Parquet Analytics Lakehouse Pack

I am Muhammad Hashir. I built this pack as a SAMPLE delivery on
synthetic data for a fictional business (Bahawalpur Home & Kitchen
Wholesale, seed 53) so a client can see exactly how I would turn
their monthly CSV / API exports into fast, trustworthy analytics on
one machine — no warehouse bill. Nothing here is real client data,
and every SAMPLE output is labelled SAMPLE.

## How I structured it

- `data/raw/` — drops exactly as they land: six monthly order CSVs
  (Jan–Jun 2026), customers/products CSVs, one June JSON API drop,
  and the planted-defect ledger I score the pipeline against.
- `data/lake/bronze/` — Parquet exactly as landed, partitioned by
  source month, each partition with that month's own schema
  (Jan–Mar genuinely have no `discount_pct` column).
- `data/lake/silver/` — typed, cleaned, deduplicated Parquet
  partitioned by order month, built by `sql/00_silver_clean.sql`,
  with a quarantine list giving one reason per rejected row.
- Gold — a DuckDB star schema (`fact_order_lines`, `dim_customer`,
  `dim_product`, `dim_date`) plus monthly / category / region /
  channel / RFM / cohort marts, built by the SQL files in `sql/`.
  The `.duckdb` file is a rebuildable cache and is not shipped.
- `outputs/` — live-formula Excel dashboard (full RFM call list),
  PDF report, 4 charts, 6 mart CSVs, quarantine CSV, and
  `lakehouse_summary.json` with counts, the partition-pruning
  proof, the benchmark, and a lake manifest (files, bytes,
  SHA-256 prefixes).

## The numbers I stand behind (SAMPLE)

9,009 raw order lines → 172 quarantined with reasons + 110 exact
duplicates + 25 conflicting duplicates removed → 8,702 silver
lines, PKR 439,537,535 revenue and PKR 147,040,994 margin,
reconciled bronze → silver → gold and recomputed independently in
plain Python. 80 type-drift rows (`"12 pcs"`, `"Rs 1,250"`) were
repaired, not dropped. 105 late-arriving lines were partitioned
into their true order month. A one-month query scans 1 of 6 silver
files (proven with `EXPLAIN ANALYZE`, asserted every run).

## Rules I applied (full detail in `docs/method.md`)

- Nothing is silently rounded, truncated or guessed: fractional
  quantities and text discounts are quarantined with named
  reasons; decimal prices and discounts are kept exact.
- Blank keys are quarantined; keys are trimmed and channel is
  normalised so real exports join and group correctly.
- Timestamps with a UTC offset land on their Asia/Karachi
  business date; DD/MM/YYYY is accepted; impossible dates are
  rejected.
- Duplicate dimension keys can never multiply revenue: exact
  duplicates are removed and counted, conflicting duplicates stop
  the run with a named error. So do renamed/missing columns,
  corrupt JSON, and unexpected extra month files — I would rather
  stop loudly than deliver a quietly wrong lake.
- Jan–Mar revenue is gross because the discount column did not
  exist yet; the mart flags it instead of blending it silently.
- DuckDB + plain Parquet is not Delta Lake or Iceberg: no ACID
  transaction log, no built-in time travel, one writer at a time.
  The snapshot is a manifest plus folder copies. I state this
  plainly because a client deserves to know what they are buying.

## How I verified it

`python3 src/run_all.py` rebuilds everything and runs
`src/checks.py` — 149 checks in my workspace, 148 in a clean
clone (one canonical-LICENSE comparison is skipped there). I recompute every headline a second
way in plain Python from the raw files, score defect detection
against the planted ledger, reconcile bronze → silver → gold,
verify partition schemas, pruning, mart/RFM/cohort aggregates,
benchmark totals and byte accounting, and workbook formulas. I
also run variant inputs through the real pipeline: whole-file
re-drop, empty months, schema drift, crafted messy rows, BOM
headers, duplicate/conflicting dimensions, corrupt inputs, an
apostrophe in the lake path, 30k extra lines, a corrupt silver
Parquet healing on rerun, and RFM determinism across rebuilds.
My review found real bugs in my own first version (non-deterministic
RFM segments, duplicate dimensions inflating gold, a BOM header
silently eating a month, `"1,200"` read as qty 1, a text discount
masquerading as unknown, integer overflow on a bulk line); each
one is fixed and covered by a regression check.

## Rerunning

```bash
pip install -r requirements.txt
python3 src/run_all.py                  # rebuild SAMPLE + all checks
python3 src/run_all.py --skip-generate  # pipeline on data/raw as-is
```

Column definitions are in `docs/data_dictionary.md`; the layer
design, cleaning rules, benchmark method and honest limits are in
`docs/method.md`.
