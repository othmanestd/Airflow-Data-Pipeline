-- Load daily store summary from raw_sales
-- Parameterized with Airflow template: {{ ds }}

INSERT INTO daily_store_summary (summary_date, store_id, store_name, total_revenue, transaction_count, unique_customers, avg_basket_size, top_category, online_pct)
SELECT
    sale_date AS summary_date,
    store_id,
    MAX(store_name) AS store_name,
    ROUND(SUM(total_amount)::numeric, 2) AS total_revenue,
    COUNT(*) AS transaction_count,
    COUNT(DISTINCT customer_id) AS unique_customers,
    ROUND(AVG(total_amount)::numeric, 2) AS avg_basket_size,
    (SELECT category FROM raw_sales r2
     WHERE r2.store_id = raw_sales.store_id AND r2.sale_date = raw_sales.sale_date
     GROUP BY category ORDER BY SUM(total_amount) DESC LIMIT 1) AS top_category,
    ROUND(100.0 * SUM(CASE WHEN channel = 'online' THEN 1 ELSE 0 END) / COUNT(*)::numeric, 1) AS online_pct
FROM raw_sales
WHERE sale_date = '{{ ds }}'
GROUP BY sale_date, store_id
ON CONFLICT (summary_date, store_id)
DO UPDATE SET
    total_revenue = EXCLUDED.total_revenue,
    transaction_count = EXCLUDED.transaction_count,
    unique_customers = EXCLUDED.unique_customers,
    avg_basket_size = EXCLUDED.avg_basket_size,
    top_category = EXCLUDED.top_category,
    online_pct = EXCLUDED.online_pct,
    created_at = CURRENT_TIMESTAMP;
