SELECT c.state, count(r.review_score) AS reviews, round(avg(r.review_score), 2) AS avg_score
FROM dw.fact_reviews r
JOIN dw.dim_customer c USING (customer_key)
WHERE c.customer_key <> -1 AND c.state IS NOT NULL AND r.review_score IS NOT NULL
GROUP BY c.state
ORDER BY avg(r.review_score), c.state
LIMIT 5;
