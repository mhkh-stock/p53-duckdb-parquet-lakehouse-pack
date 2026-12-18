-- Analysis queries a client would ask next. Each is runnable in the
-- built DuckDB database (data/processed/lakehouse.duckdb, rebuildable)
-- or directly over the silver Parquet with read_parquet(...).

-- Q1. Revenue and margin by month (the headline trend)
SELECT order_month, orders, revenue_pkr, margin_pkr, avg_order_value_pkr
FROM mart_monthly ORDER BY order_month;

-- Q2. Which category earns the most, and is its share growing?
SELECT order_month, category, revenue_pkr, revenue_share_pct
FROM mart_category_month ORDER BY order_month, revenue_pkr DESC;

-- Q3. Region league table over the whole period
SELECT region, SUM(orders) AS orders, SUM(revenue_pkr) AS revenue_pkr,
       SUM(margin_pkr) AS margin_pkr
FROM mart_region_month GROUP BY region ORDER BY revenue_pkr DESC;

-- Q4. Channel mix shift, Jan vs Jun
SELECT channel,
       SUM(revenue_pkr) FILTER (WHERE order_month = '2026-01') AS jan_revenue,
       SUM(revenue_pkr) FILTER (WHERE order_month = '2026-06') AS jun_revenue
FROM mart_channel_month GROUP BY channel ORDER BY jun_revenue DESC;

-- Q5. Top 20 customers by revenue, with RFM segment
SELECT customer_id, customer_name, region, orders, revenue_pkr, segment_label
FROM mart_customer_rfm ORDER BY revenue_pkr DESC LIMIT 20;

-- Q6. How many customers are Champions vs At risk / Dormant?
SELECT segment_label, COUNT(*) AS customers, SUM(revenue_pkr) AS revenue_pkr
FROM mart_customer_rfm GROUP BY segment_label ORDER BY revenue_pkr DESC;

-- Q7. Cohort retention: do newer cohorts come back?
SELECT cohort_month, month_offset, active_customers, retention_pct
FROM mart_cohort_retention ORDER BY cohort_month, month_offset;

-- Q8. Discount cost since the column appeared (Apr-Jun only;
--     Jan-Mar discount is unknown, never assumed in this query)
SELECT order_month,
       SUM(qty * unit_price_pkr) AS gross_pkr,
       SUM(line_revenue_pkr) AS net_pkr,
       SUM(qty * unit_price_pkr) - SUM(line_revenue_pkr) AS discount_given_pkr
FROM fact_order_lines WHERE discount_known
GROUP BY order_month ORDER BY order_month;

-- Q9. Partition pruning proof (run over the silver lake folder):
--     EXPLAIN ANALYZE shows "Scanning Files: 1/6" for one month.
-- SELECT SUM(line_revenue_pkr)
-- FROM read_parquet('data/lake/silver/orders/**/*.parquet',
--                   hive_partitioning = true)
-- WHERE order_month = '2026-06';
