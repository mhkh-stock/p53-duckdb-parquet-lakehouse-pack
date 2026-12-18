-- Gold star schema inside the DuckDB database file (rebuildable,
-- not shipped). {silver_glob} / {silver_customers} / {silver_products}
-- are filled by src/pipeline.py.
CREATE OR REPLACE TABLE dim_customer AS
SELECT * FROM read_parquet('{silver_customers}');

CREATE OR REPLACE TABLE dim_product AS
SELECT * FROM read_parquet('{silver_products}');

CREATE OR REPLACE TABLE dim_date AS
SELECT CAST(d AS DATE) AS order_date,
       strftime(d, '%Y-%m') AS order_month,
       CAST(strftime(d, '%Y') AS INTEGER) AS order_year,
       CAST(strftime(d, '%m') AS INTEGER) AS month_no,
       strftime(d, '%B') AS month_name
FROM (SELECT DISTINCT order_date AS d
      FROM read_parquet('{silver_glob}', hive_partitioning = true));

CREATE OR REPLACE TABLE fact_order_lines AS
SELECT s.order_line_id, s.order_id, s.order_date, s.order_month,
       s.customer_id, s.product_id, s.channel, s.qty,
       s.unit_price_pkr, s.discount_pct, s.discount_known,
       s.line_revenue_pkr,
       CAST(CAST(s.qty AS DECIMAL(24, 2)) * p.unit_cost_pkr
            AS DECIMAL(18, 2)) AS line_cost_pkr,
       s.line_revenue_pkr
           - CAST(CAST(s.qty AS DECIMAL(24, 2)) * p.unit_cost_pkr
                  AS DECIMAL(18, 2)) AS line_margin_pkr
FROM read_parquet('{silver_glob}', hive_partitioning = true) s
JOIN dim_product p USING (product_id);
