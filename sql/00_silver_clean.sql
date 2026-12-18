-- Silver: typed, cleaned, deduplicated order lines from bronze Parquet.
-- {bronze_glob} is filled by src/pipeline.py. union_by_name=true is the
-- schema-evolution mechanism: Jan-Mar partitions have no discount_pct
-- column, Apr-Jun do; missing column reads as NULL, never an error.
--
-- Parsing policy (nothing is silently rounded, truncated or guessed):
--   qty     whole units only; "12 pcs", "1,200", "+12", "12.0" repair
--           to 12 / 1200; a fractional "12.5" is quarantined
--           (invalid_qty), never truncated to 12.
--   price   exact decimal rupees; "Rs 1,250", "Rs. 1,250.50",
--           "PKR 500" repair exactly; more than 2 decimal places or
--           other text is quarantined (invalid_price), never rounded.
--   discount percent as a decimal; "10%" and "10.5" are valid; text
--           like "abc" is quarantined (invalid_discount) -- it must
--           never masquerade as "discount unknown" the way a missing
--           Jan-Mar column legitimately does.
--   dates   ISO date, ISO datetime (date part), a timestamp with a
--           UTC offset converted to the Asia/Karachi business date,
--           or DD/MM/YYYY. Impossible dates are quarantined.
--   keys    trimmed; channel trimmed and lower-cased. Blank
--           order_line_id / order_id / channel are quarantined --
--           blank line ids must never collapse into one dedupe group.
-- Quarantine reason priority: null key > bad date > invalid numeric
-- > non-positive numeric > orphan key > discount. One reason per row.
CREATE OR REPLACE TEMP TABLE silver_classified AS
WITH raw AS (
    SELECT *,
           NULLIF(TRIM(order_line_id), '') AS order_line_id_t,
           NULLIF(TRIM(order_id), '') AS order_id_t,
           NULLIF(TRIM(customer_id), '') AS customer_id_t,
           NULLIF(TRIM(product_id), '') AS product_id_t,
           NULLIF(LOWER(TRIM(channel)), '') AS channel_t,
           CASE
               WHEN TRIM(CAST(order_date AS VARCHAR))
                    ~ '(Z|[+-][0-9]{2}:[0-9]{2})$'
                   THEN (TRY_CAST(TRIM(CAST(order_date AS VARCHAR))
                                  AS TIMESTAMPTZ)
                         AT TIME ZONE 'Asia/Karachi')::DATE
               WHEN TRIM(CAST(order_date AS VARCHAR)) LIKE '%/%'
                   THEN TRY_STRPTIME(TRIM(CAST(order_date AS VARCHAR)),
                                     '%d/%m/%Y')::DATE
               ELSE TRY_CAST(NULLIF(TRIM(CAST(order_date AS VARCHAR)),
                                    '') AS DATE)
           END AS order_date_t,
           CASE WHEN regexp_matches(
                    TRIM(CAST(qty AS VARCHAR)),
                    '(?i)^[+-]?([0-9]{1,3}(,[0-9]{3})+|[0-9]+)'
                    '(\.0+)?\s*(pcs)?$')
                THEN TRY_CAST(replace(
                         regexp_replace(
                             TRIM(CAST(qty AS VARCHAR)),
                             '(?i)\s*pcs$', ''),
                         ',', '') AS BIGINT)
           END AS qty_t,
           CASE WHEN regexp_matches(
                    TRIM(CAST(unit_price_pkr AS VARCHAR)),
                    '(?i)^[+-]?(rs\.?|pkr)?\s*[+-]?'
                    '([0-9]{1,3}(,[0-9]{3})+|[0-9]+)(\.[0-9]{1,2})?$')
                THEN TRY_CAST(replace(replace(replace(replace(replace(
                         LOWER(TRIM(CAST(unit_price_pkr AS VARCHAR))),
                         'rs.', ''), 'rs', ''), 'pkr', ''), ',', ''),
                         ' ', '')
                         AS DECIMAL(18, 2))
           END AS unit_price_t,
           CASE WHEN discount_pct IS NULL
                     OR TRIM(CAST(discount_pct AS VARCHAR)) = ''
                THEN NULL
                WHEN regexp_matches(
                    TRIM(CAST(discount_pct AS VARCHAR)),
                    '^[+-]?[0-9]+(\.[0-9]{1,2})?\s*%?$')
                THEN TRY_CAST(replace(
                         TRIM(CAST(discount_pct AS VARCHAR)), '%', '')
                         AS DECIMAL(9, 2))
           END AS discount_t,
           (discount_pct IS NOT NULL
            AND TRIM(CAST(discount_pct AS VARCHAR)) <> ''
            AND NOT regexp_matches(
                    TRIM(CAST(discount_pct AS VARCHAR)),
                    '^[+-]?[0-9]+(\.[0-9]{1,2})?\s*%?$'))
               AS discount_invalid
    FROM read_parquet('{bronze_glob}', hive_partitioning = true,
                      union_by_name = true)
)
SELECT *,
    CASE
        WHEN order_line_id_t IS NULL THEN 'null_order_line_id'
        WHEN order_id_t IS NULL THEN 'null_order_id'
        WHEN customer_id_t IS NULL THEN 'null_customer_id'
        WHEN product_id_t IS NULL THEN 'null_product_id'
        WHEN channel_t IS NULL THEN 'null_channel'
        WHEN order_date_t IS NULL THEN 'bad_order_date'
        WHEN qty_t IS NULL THEN 'invalid_qty'
        WHEN qty_t <= 0 THEN 'negative_qty'
        WHEN unit_price_t IS NULL THEN 'invalid_price'
        WHEN unit_price_t <= 0 THEN 'nonpositive_price'
        WHEN customer_id_t NOT IN (SELECT customer_id
                                   FROM dim_customer_src)
            THEN 'orphan_customer_id'
        WHEN product_id_t NOT IN (SELECT product_id
                                  FROM dim_product_src)
            THEN 'orphan_product_id'
        WHEN discount_invalid THEN 'invalid_discount'
        WHEN discount_t IS NOT NULL
             AND (discount_t < 0 OR discount_t > 100)
            THEN 'discount_out_of_range'
    END AS quarantine_reason,
    (LOWER(CAST(qty AS VARCHAR)) LIKE '%pcs') AS qty_was_text,
    (LOWER(TRIM(CAST(unit_price_pkr AS VARCHAR))) LIKE 'rs%'
     OR LOWER(TRIM(CAST(unit_price_pkr AS VARCHAR))) LIKE 'pkr%')
        AS price_was_text
FROM raw;

-- Dedupe among valid rows: latest ingest wins per order_line_id.
CREATE OR REPLACE TEMP TABLE silver_ranked AS
SELECT *,
       ROW_NUMBER() OVER (PARTITION BY order_line_id_t
                          ORDER BY _ingest_seq DESC) AS rn
FROM silver_classified
WHERE quarantine_reason IS NULL;

CREATE OR REPLACE TEMP TABLE silver_orders AS
SELECT order_line_id_t AS order_line_id, order_id_t AS order_id,
       order_date_t AS order_date,
       strftime(order_date_t, '%Y-%m') AS order_month,
       customer_id_t AS customer_id, product_id_t AS product_id,
       channel_t AS channel, qty_t AS qty,
       unit_price_t AS unit_price_pkr,
       CAST(COALESCE(discount_t, 0) AS DECIMAL(5, 2))
           AS discount_pct,
       (discount_t IS NOT NULL) AS discount_known,
       -- DECIMAL(18,2): exact to the paisa, per-line cap ~PKR 1e16;
       -- the old INTEGER multiplication overflowed at 100k x 100k
       CAST(CAST(qty_t AS DECIMAL(24, 2)) * unit_price_t
            * (100 - COALESCE(discount_t, 0)) / 100
            AS DECIMAL(18, 2)) AS line_revenue_pkr,
       _source_file, source_month, _ingest_seq
FROM silver_ranked
WHERE rn = 1;
