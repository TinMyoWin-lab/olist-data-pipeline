import pytest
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


@pytest.mark.parametrize("delivered, estimated, expected", [
    ("2018-06-01 23:59:59", "2018-06-01 00:00:00", False),
    ("2018-06-02 00:00:00", "2018-06-01 23:59:59", True),
    (None, "2018-06-01 00:00:00", None),
    ("2018-06-01 00:00:00", None, None),
])
def test_lateness_uses_calendar_days(delivered, estimated, expected):
    raw = pd.DataFrame([{
        "order_id": "o1", "customer_id": "c1", "order_status": "delivered",
        "order_purchase_timestamp": "2018-05-01 00:00:00",
        "order_approved_at": None, "order_delivered_carrier_date": None,
        "order_delivered_customer_date": delivered,
        "order_estimated_delivery_date": estimated,
    }])
    late = transform_orders(raw).at[0, "is_late"]
    if expected is None:
        assert pd.isna(late)
    else:
        assert bool(late) is expected
