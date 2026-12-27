SELECT t.payment_type, count(*) AS payments, sum(p.payment_value) AS total_brl
FROM dw.fact_payments p
JOIN dw.dim_payment_type t USING (payment_type_key)
GROUP BY t.payment_type
ORDER BY total_brl DESC, t.payment_type;
