-- Count each delivered order once, even when it has several items or reviews.
WITH deliveries AS (
    SELECT DISTINCT order_id, delivered_date_key > estimated_date_key AS late
    FROM dw.fact_order_items
    WHERE order_status = 'delivered'
      AND delivered_date_key > 0 AND estimated_date_key > 0
), scores AS (
    SELECT order_id, avg(review_score) AS score
    FROM dw.fact_reviews
    GROUP BY order_id
)
SELECT CASE WHEN late THEN 'Late' ELSE 'On time' END AS delivery,
       count(*) AS orders,
       count(score) AS reviewed_orders,
       round(avg(score), 2) AS avg_score,
       round(100.0 * count(*) FILTER (WHERE score <= 2) / nullif(count(score), 0), 1) AS low_score_pct
FROM deliveries LEFT JOIN scores USING (order_id)
GROUP BY late
ORDER BY late;
