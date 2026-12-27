import pandas as pd

from etl_pipeline import transform_orders


def test_status_is_cleaned():
    raw = pd.DataFrame({
        "order_id": ["o1"],
        "customer_id": ["c1"],
        "order_status": ["  Delivered "],
        "order_purchase_timestamp": ["2017-10-02 10:56:33"],
        "order_approved_at": ["2017-10-02 11:07:15"],
        "order_delivered_carrier_date": [None],
        "order_delivered_customer_date": [None],
        "order_estimated_delivery_date": ["2017-10-18 00:00:00"],
    })

    df = transform_orders(raw)

    assert df["order_status"][0] == "delivered"


def test_bad_date_becomes_nat():
    raw = pd.DataFrame({
        "order_id": ["o1"],
        "customer_id": ["c1"],
        "order_status": ["delivered"],
        "order_purchase_timestamp": ["2017-13-45"],
        "order_approved_at": ["2017-10-02 11:07:15"],
        "order_delivered_carrier_date": [None],
        "order_delivered_customer_date": [None],
        "order_estimated_delivery_date": ["2017-10-18 00:00:00"],
    })

    df = transform_orders(raw)

    assert pd.isna(df["purchase_ts"][0])
