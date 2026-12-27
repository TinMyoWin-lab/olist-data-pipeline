import pandas as pd
import pytest

from etl_pipeline import DataQualityError, limit, new_rows, to_run_id


def test_only_items_from_new_orders_are_loaded():
    orders = pd.DataFrame({
        "order_id": ["old", "new"],
        "purchase_ts": pd.to_datetime(["2018-01-01", "2018-01-02"]),
    })
    items = pd.DataFrame({"order_id": ["old", "new", "new", "missing"]})
    batch, lines, orphans = new_rows(orders, items, orders.purchase_ts.min())
    assert list(batch.order_id) == ["new"]
    assert list(lines.order_id) == ["new", "new"]
    assert orphans == 1


@pytest.mark.parametrize("total,allowed", [(50, 10), (2000, 20)])
def test_quarantine_limit(total, allowed):
    limit("staging", "items", allowed, total)
    with pytest.raises(DataQualityError):
        limit("staging", "items", allowed + 1, total)


def test_airflow_and_cli_share_run_id():
    run_id = to_run_id("manual__2018-01-02")
    assert to_run_id(run_id) == run_id == to_run_id("manual__2018-01-02")
