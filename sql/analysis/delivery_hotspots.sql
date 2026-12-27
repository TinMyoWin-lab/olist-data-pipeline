-- A multi-seller order counts once per seller and once overall for its state.
WITH deliveries AS (
    SELECT i.order_id, c.state, s.seller_id,
           i.delivered_date_key > i.estimated_date_key AS late
    FROM dw.fact_order_items i
    JOIN dw.dim_customer c USING (customer_key)
    JOIN dw.dim_seller s USING (seller_key)
    WHERE i.order_status = 'delivered'
      AND i.delivered_date_key > 0 AND i.estimated_date_key > 0
), totals AS (
    SELECT CASE WHEN grouping(state) = 0 THEN 'state' ELSE 'seller' END AS level,
           coalesce(state, seller_id) AS location_or_seller,
           count(DISTINCT order_id) AS delivered,
           count(DISTINCT order_id) FILTER (WHERE late) AS late
    FROM deliveries
    GROUP BY GROUPING SETS ((state), (seller_id))
)
SELECT level, location_or_seller, delivered, late, round(100.0 * late / delivered, 2) AS late_pct
FROM (
    SELECT *, row_number() OVER (PARTITION BY level ORDER BY late DESC, location_or_seller) AS position
    FROM totals
) ranked
WHERE position <= 5
ORDER BY level, position;
