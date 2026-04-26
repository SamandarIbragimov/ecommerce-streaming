-- Revenue by product
SELECT
    product,
    COUNT(*)                        AS total_orders,
    SUM(quantity)                   AS units_sold,
    ROUND(SUM(price * quantity), 2) AS total_revenue
FROM {{ ref('stg_orders') }}
GROUP BY product
ORDER BY total_revenue DESC