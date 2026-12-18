-- RFM-lite (recency / frequency / monetary, quintile scores) and a
-- first-order-month cohort retention mart. Reference date is the
-- last order date in the SAMPLE, stated in the output.
-- NTILE ties are broken deterministically (the other RFM measures,
-- then customer_id): without a tie-breaker DuckDB assigns tied
-- customers to quintiles in arbitrary order, so segment counts and
-- segment revenue changed between identical rebuilds.
CREATE OR REPLACE TABLE mart_customer_rfm AS
WITH agg AS (
    SELECT customer_id,
           MAX(order_date) AS last_order_date,
           COUNT(DISTINCT order_id) AS orders,
           SUM(line_revenue_pkr) AS revenue_pkr
    FROM fact_order_lines
    GROUP BY customer_id
),
scored AS (
    SELECT *,
           (SELECT MAX(order_date) FROM fact_order_lines) AS reference_date,
           DATE_DIFF('day', last_order_date,
                     (SELECT MAX(order_date) FROM fact_order_lines))
               AS recency_days,
           NTILE(5) OVER (ORDER BY DATE_DIFF(
               'day', last_order_date,
               (SELECT MAX(order_date) FROM fact_order_lines)) DESC,
               revenue_pkr, customer_id) AS r_score,
           NTILE(5) OVER (ORDER BY orders, revenue_pkr,
                          customer_id) AS f_score,
           NTILE(5) OVER (ORDER BY revenue_pkr, orders,
                          customer_id) AS m_score
    FROM agg
)
SELECT s.customer_id, c.customer_name, c.segment, c.region,
       s.reference_date, s.last_order_date, s.recency_days,
       s.orders, s.revenue_pkr, s.r_score, s.f_score, s.m_score,
       s.r_score + s.f_score + s.m_score AS rfm_total,
       CASE WHEN s.r_score >= 4 AND s.f_score >= 4 THEN 'Champions'
            WHEN s.r_score <= 2 AND s.f_score >= 3 THEN 'At risk'
            WHEN s.f_score <= 2 AND s.r_score >= 4 THEN 'New / promising'
            WHEN s.r_score <= 2 THEN 'Dormant'
            ELSE 'Regular' END AS segment_label
FROM scored s
JOIN dim_customer c USING (customer_id)
ORDER BY rfm_total DESC, revenue_pkr DESC, s.customer_id;

CREATE OR REPLACE TABLE mart_cohort_retention AS
WITH firsts AS (
    SELECT customer_id, MIN(order_month) AS cohort_month
    FROM fact_order_lines GROUP BY customer_id
),
sizes AS (
    SELECT cohort_month, COUNT(*) AS cohort_customers
    FROM firsts GROUP BY cohort_month
)
SELECT f.cohort_month, x.order_month AS active_month,
       DATE_DIFF('month', CAST(f.cohort_month || '-01' AS DATE),
                 CAST(x.order_month || '-01' AS DATE)) AS month_offset,
       COUNT(DISTINCT x.customer_id) AS active_customers,
       s.cohort_customers,
       ROUND(100.0 * COUNT(DISTINCT x.customer_id) / s.cohort_customers, 1)
           AS retention_pct
FROM firsts f
JOIN (SELECT DISTINCT customer_id, order_month FROM fact_order_lines) x
  USING (customer_id)
JOIN sizes s USING (cohort_month)
GROUP BY f.cohort_month, x.order_month, s.cohort_customers
ORDER BY f.cohort_month, month_offset;
