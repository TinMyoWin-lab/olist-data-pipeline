DO $$
BEGIN
    IF (SELECT count(*) = 3 AND sum(price) = 60.50 AND sum(freight_value) = 6
                   AND min(customer_key) > 0 AND min(product_key) > 0 AND min(seller_key) > 0
            FROM dw.fact_order_items) IS NOT TRUE THEN
        RAISE EXCEPTION 'Unexpected order items or dimension keys';
    END IF;
    IF (SELECT count(*) = 3 AND sum(payment_value) = 66.50 AND min(payment_type_key) > 0
            FROM dw.fact_payments) IS NOT TRUE THEN
        RAISE EXCEPTION 'Split payment lost or duplicated';
    END IF;
    IF (SELECT count(*) = 2 AND sum(review_score) = 7 AND min(review_date_key) > 0
            FROM dw.fact_reviews) IS NOT TRUE THEN
        RAISE EXCEPTION 'Review grain or date lookup failed';
    END IF;
    IF (SELECT is_late FROM staging.orders WHERE order_id = 'o1') IS DISTINCT FROM false
       OR (SELECT is_late FROM staging.orders WHERE order_id = 'o2') IS DISTINCT FROM true THEN
        RAISE EXCEPTION 'Expected one same-day delivery and one late delivery';
    END IF;
    IF (SELECT last_loaded_ts FROM staging.etl_control WHERE table_name = 'etl_pipeline')
       IS DISTINCT FROM timestamp '2018-01-02 09:00:00' THEN
        RAISE EXCEPTION 'Incorrect incremental watermark';
    END IF;
END $$;
