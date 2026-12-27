from collections import namedtuple

import pytest

from load_warehouse import check_review_grain

Review = namedtuple("Review", ["review_id", "order_id"])


def test_review_id_can_span_orders():
    check_review_grain([Review("r1", "o1"), Review("r1", "o2")])


@pytest.mark.parametrize("key", [("r1", "o1"), (None, "o2"), ("r2", None)])
def test_invalid_review_key(key):
    with pytest.raises(ValueError, match="review_id, order_id"):
        check_review_grain([Review("r1", "o1"), Review(*key)])
