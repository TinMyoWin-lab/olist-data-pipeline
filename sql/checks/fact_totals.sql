SELECT 'fact_order_items' AS fact, count(*) AS rows, sum(price) AS total, 'price' AS measure
FROM dw.fact_order_items
UNION ALL
SELECT 'fact_payments', count(*), sum(payment_value), 'payment_value'
FROM dw.fact_payments
UNION ALL
SELECT 'fact_reviews', count(*), sum(review_score), 'review_score'
FROM dw.fact_reviews
ORDER BY fact;
