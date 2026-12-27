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


def test_undated_orders_and_items_reach_validation_after_watermark():
    orders = pd.DataFrame({
        "order_id": ["old", "bad", "new"],
        "purchase_ts": pd.to_datetime(["2018-01-01", None, "2018-01-02"]),
    })
    items = pd.DataFrame({"order_id": ["old", "bad", "new"]})
    batch, lines, _ = new_rows(orders, items, "2018-01-01")
    assert list(batch.order_id) == ["bad", "new"]
    assert list(lines.order_id) == ["bad", "new"]
    assert batch.purchase_ts.max() == pd.Timestamp("2018-01-02")


@pytest.mark.parametrize("watermark", [None, pd.Timestamp("2018-01-01")])
def test_undated_batch_is_quarantined_without_advancing(monkeypatch, watermark):
    from unittest.mock import MagicMock

    import etl_pipeline as pipeline

    raw = {name: pd.DataFrame(columns=cols) for name, cols in pipeline.REQUIRED.items()}
    raw["orders"].loc[0] = dict(order_id="o", customer_id="c", order_status="created",
                                order_purchase_timestamp="bad-date")
    raw["items"].loc[0] = dict(order_id="o", order_item_id=1, product_id="p",
                               seller_id="s", price=10, freight_value=1)
    raw["customers"].loc[0] = dict(customer_id="c")
    raw["products"].loc[0] = dict(product_id="p")
    raw["sellers"].loc[0] = dict(seller_id="s")
    rejected = {}
    monkeypatch.setattr(pipeline, "extract", lambda *args, **kwargs: raw)
    monkeypatch.setattr(pipeline, "read_watermark", lambda cur: watermark)
    monkeypatch.setattr(pipeline, "save_results", lambda *args: None)
    monkeypatch.setattr(pipeline, "save_quarantine",
                        lambda conn, run, table, rows: rejected.update({table: rows}))
    summary = {}
    pipeline.step_staging(MagicMock(), None, "test", {}, summary)
    assert summary["wm_to"] == watermark
    assert summary["rows_rejected"] == 2
    assert "invalid purchase date" in rejected["staging.orders_quarantine"].at[0, "dq_reason"]
    assert "order quarantined" in rejected["staging.order_items_quarantine"].at[0, "dq_reason"]
