-- Gold marts: the tables a dashboard actually reads.
CREATE OR REPLACE TABLE mart_monthly AS
SELECT order_month,
       COUNT(DISTINCT order_id) AS orders,
       COUNT(*) AS order_lines,
       COUNT(DISTINCT customer_id) AS active_customers,
       SUM(qty) AS units,
       SUM(line_revenue_pkr) AS revenue_pkr,
       SUM(line_margin_pkr) AS margin_pkr,
       ROUND(SUM(line_revenue_pkr) / COUNT(DISTINCT order_id), 2)
           AS avg_order_value_pkr,
       BOOL_AND(discount_known) AS discount_known_all_lines
FROM fact_order_lines
GROUP BY order_month
ORDER BY order_month;

CREATE OR REPLACE TABLE mart_category_month AS
SELECT f.order_month, p.category,
       COUNT(*) AS order_lines,
       SUM(f.qty) AS units,
       SUM(f.line_revenue_pkr) AS revenue_pkr,
       SUM(f.line_margin_pkr) AS margin_pkr,
       ROUND(100.0 * SUM(f.line_revenue_pkr)
             / SUM(SUM(f.line_revenue_pkr)) OVER (PARTITION BY f.order_month), 2)
           AS revenue_share_pct
FROM fact_order_lines f
JOIN dim_product p USING (product_id)
GROUP BY f.order_month, p.category
ORDER BY f.order_month, revenue_pkr DESC;

CREATE OR REPLACE TABLE mart_region_month AS
SELECT f.order_month, c.region,
       COUNT(DISTINCT f.order_id) AS orders,
       COUNT(DISTINCT f.customer_id) AS active_customers,
       SUM(f.line_revenue_pkr) AS revenue_pkr,
       SUM(f.line_margin_pkr) AS margin_pkr
FROM fact_order_lines f
JOIN dim_customer c USING (customer_id)
GROUP BY f.order_month, c.region
ORDER BY f.order_month, revenue_pkr DESC;

CREATE OR REPLACE TABLE mart_channel_month AS
SELECT order_month, channel,
       COUNT(DISTINCT order_id) AS orders,
       SUM(line_revenue_pkr) AS revenue_pkr,
       ROUND(100.0 * SUM(line_revenue_pkr)
             / SUM(SUM(line_revenue_pkr)) OVER (PARTITION BY order_month), 2)
           AS revenue_share_pct
FROM fact_order_lines
GROUP BY order_month, channel
ORDER BY order_month, revenue_pkr DESC;
