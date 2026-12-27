SELECT to_char(d.full_date, 'YYYY-MM') AS review_month,
       count(r.review_score) AS reviews, round(avg(r.review_score), 2) AS avg_score
FROM dw.fact_reviews r
JOIN dw.dim_date d ON d.date_key = r.review_date_key
WHERE d.date_key <> -1
GROUP BY review_month
ORDER BY review_month;
