-- Example consumption queries (Gold)

-- Revenue by month
SELECT
  d.year,
  d.month,
  SUM(f.net_total) AS revenue_net
FROM main.ecommerce.fact_order_items f
JOIN main.ecommerce.dim_date d ON f.date_sk = d.date_sk
GROUP BY d.year, d.month
ORDER BY d.year, d.month;

-- Top products by revenue
SELECT
  p.category,
  p.product_name,
  SUM(f.net_total) AS revenue_net
FROM main.ecommerce.fact_order_items f
JOIN main.ecommerce.dim_product p ON f.product_sk = p.product_sk
GROUP BY p.category, p.product_name
ORDER BY revenue_net DESC
LIMIT 20;
