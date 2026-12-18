# Data dictionary — P53 (SAMPLE)

## Raw / bronze order lines

| Column | Type (bronze) | Meaning |
|---|---|---|
| order_line_id | text | Unique line key; dedupe key in silver |
| order_id | text | Order the line belongs to |
| order_date | text | As landed; may be impossible/unparseable (quarantined) |
| customer_id | text | FK to customers; may be blank or orphan (quarantined) |
| product_id | text | FK to products; may be blank or orphan (quarantined) |
| channel | text | wholesale / retail / online |
| qty | text | May carry type drift, e.g. `12 pcs` (repaired) |
| unit_price_pkr | text | May carry type drift, e.g. `Rs 1,250` (repaired) |
| discount_pct | text | **Only from the April drop**; absent Jan–Mar |
| _source_file | text | Lineage: file the row landed in |
| source_month | partition | Month of the file (arrival), not the order |
| _ingest_seq | integer | Global ingest order; dedupe tie-breaker |

## Silver order lines (`data/lake/silver/orders/order_month=YYYY-MM/`)

| Column | Type | Meaning |
|---|---|---|
| order_line_id, order_id | text | Keys, trimmed, deduplicated; blank is quarantined |
| order_date | date | Validated real date (Asia/Karachi date for offset timestamps) |
| order_month | partition | `YYYY-MM` of order_date |
| customer_id, product_id | text | Trimmed, validated FKs |
| channel | text | Trimmed, lower-cased (wholesale / retail / online in the SAMPLE) |
| qty | bigint | Whole units > 0; fractional qty is quarantined |
| unit_price_pkr | decimal(18,2) | Exact rupees > 0, never rounded |
| discount_pct | decimal(5,2) | 0–100; 0 when unknown |
| discount_known | boolean | false when no discount was sent (Jan–Mar column absent, or blank) |
| line_revenue_pkr | decimal(18,2) | qty × price × (100 − discount) / 100 |
| _source_file, source_month, _ingest_seq | lineage | Trace back to bronze |

## Dimensions

- `dim_customer`: customer_id, customer_name, segment
  (kirana_store / restaurant / hotel / online_reseller / institution),
  city, region (South Punjab / Central Punjab / Sindh /
  Khyber Pakhtunkhwa), signup_month. 420 SAMPLE customers.
- `dim_product`: product_id, product_name, category (Cookware /
  Small Appliances / Dinnerware / Storage & Organisation / Cleaning),
  list_price_pkr, unit_cost_pkr (decimal(18,2), validated
  non-negative; keys unique). 120 SAMPLE products.
- `dim_date`: order_date, order_month, order_year, month_no, month_name.

## Gold fact & marts

- `fact_order_lines`: silver lines + line_cost_pkr
  (qty × unit_cost) + line_margin_pkr (revenue − cost).
- `mart_monthly`: orders, order_lines, active_customers, units,
  revenue_pkr, margin_pkr, avg_order_value_pkr,
  discount_known_all_lines (false = gross month).
- `mart_category_month` / `mart_region_month` / `mart_channel_month`:
  revenue, margin where applicable, revenue_share_pct within month.
- `mart_customer_rfm`: recency_days vs last order date in data,
  orders, revenue_pkr, r/f/m quintile scores (5 = best), rfm_total,
  segment_label (Champions / At risk / New / promising / Dormant /
  Regular).
- `mart_cohort_retention`: cohort_month (first order month),
  active_month, month_offset, active_customers, cohort_customers,
  retention_pct.

## Outputs

- `quarantine_SAMPLE.csv`: rejected rows with `quarantine_reason`
  (one per row; priority in docs/method.md). Reasons:
  `null_order_line_id`, `null_order_id`, `null_customer_id`,
  `null_product_id`, `null_channel`, `bad_order_date`,
  `invalid_qty`, `negative_qty`, `invalid_price`,
  `nonpositive_price`, `orphan_customer_id`, `orphan_product_id`,
  `invalid_discount`, `discount_out_of_range`.
- `lakehouse_summary.json`: counts, quarantine by reason, pruning
  proof, benchmark, lake file manifest (path, bytes, SHA-256 prefix).
