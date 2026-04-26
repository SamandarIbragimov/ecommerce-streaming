-- Cleans and casts raw_orders
SELECT
    order_id,
    TRIM(customer)          AS customer,
    product,
    quantity,
    price,
    created_at::timestamp   AS ordered_at
FROM {{ source('ecommerce', 'raw_orders') }}