-- Silver: typed, cleaned, deduplicated order lines from bronze Parquet.
-- {bronze_glob} is filled by src/pipeline.py. union_by_name=true is the
-- schema-evolution mechanism: Jan-Mar partitions have no discount_pct
-- column, Apr-Jun do; missing column reads as NULL, never an error.
-- Quarantine reason priority: null key > bad date > invalid numeric
-- > orphan key > discount out of range. One reason per row.
CREATE OR REPLACE TEMP TABLE silver_classified AS
WITH raw AS (
    SELECT *,
           TRY_CAST(NULLIF(TRIM(order_date), '') AS DATE) AS order_date_t,
           TRY_CAST(regexp_extract(TRIM(CAST(qty AS VARCHAR)), '^(-?\d+)', 1)
                    AS INTEGER) AS qty_t,
           TRY_CAST(replace(replace(TRIM(CAST(unit_price_pkr AS VARCHAR)),
                                    'Rs', ''), ',', '')
                    AS INTEGER) AS unit_price_t,
           TRY_CAST(discount_pct AS INTEGER) AS discount_t
    FROM read_parquet('{bronze_glob}', hive_partitioning = true,
                      union_by_name = true)
)
SELECT *,
    CASE
        WHEN customer_id IS NULL OR TRIM(customer_id) = '' THEN 'null_customer_id'
        WHEN product_id IS NULL OR TRIM(product_id) = '' THEN 'null_product_id'
        WHEN order_date_t IS NULL THEN 'bad_order_date'
        WHEN qty_t IS NULL OR qty_t <= 0 THEN 'negative_qty'
        WHEN unit_price_t IS NULL OR unit_price_t <= 0 THEN 'nonpositive_price'
        WHEN customer_id NOT IN (SELECT customer_id FROM dim_customer_src)
            THEN 'orphan_customer_id'
        WHEN product_id NOT IN (SELECT product_id FROM dim_product_src)
            THEN 'orphan_product_id'
        WHEN discount_t IS NOT NULL AND (discount_t < 0 OR discount_t > 100)
            THEN 'discount_out_of_range'
    END AS quarantine_reason,
    (CAST(qty AS VARCHAR) LIKE '%pcs') AS qty_was_text,
    (CAST(unit_price_pkr AS VARCHAR) LIKE 'Rs%') AS price_was_text
FROM raw;

-- Dedupe among valid rows: latest ingest wins per order_line_id.
CREATE OR REPLACE TEMP TABLE silver_ranked AS
SELECT *,
       ROW_NUMBER() OVER (PARTITION BY order_line_id
                          ORDER BY _ingest_seq DESC) AS rn
FROM silver_classified
WHERE quarantine_reason IS NULL;

CREATE OR REPLACE TEMP TABLE silver_orders AS
SELECT order_line_id, order_id, order_date_t AS order_date,
       strftime(order_date_t, '%Y-%m') AS order_month,
       customer_id, product_id, channel, qty_t AS qty,
       unit_price_t AS unit_price_pkr,
       COALESCE(discount_t, 0) AS discount_pct,
       (discount_t IS NOT NULL) AS discount_known,
       CAST(qty_t * unit_price_t * (100 - COALESCE(discount_t, 0)) / 100.0
            AS DECIMAL(14, 2)) AS line_revenue_pkr,
       _source_file, source_month, _ingest_seq
FROM silver_ranked
WHERE rn = 1;
