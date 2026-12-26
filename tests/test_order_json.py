import json
import unittest
from datetime import datetime, timedelta, timezone

from blinkut.checkout.schemas import Order, OrderView


def order(**changes) -> Order:
    base = dict(id="ord_1", status="PENDING_PAYMENT", user_id="usr_1", reservation_id="res_1", store_id="s1",
                product_id="p1", qty=2, amount_paise=19_999, payment_id=None, refund_status="NONE",
                failure_reason=None, created_at=datetime(2026, 12, 27, 3, 22, 48, 123456, tzinfo=timezone.utc),
                updated_at=datetime(2026, 12, 27, 3, 22, 48, tzinfo=timezone.utc))
    return Order(**{**base, **changes})


class OrderJson(unittest.TestCase):
    """The fast path must send exactly what the pydantic model sent before."""

    def assert_same(self, o: Order) -> None:
        self.assertEqual(OrderView.json(o).decode(), OrderView.of(o).model_dump_json())

    def test_same_bytes_as_the_model(self):
        self.assert_same(order())
        self.assert_same(order(status="CANCELLED", payment_id="pay_1", failure_reason="PAYMENT_FAILED",
                               amount_paise=100))
        ist = timezone(timedelta(hours=5, minutes=30))  # whatever zone the driver hands back
        self.assert_same(order(created_at=datetime(2026, 12, 27, 8, 52, 48, 5, tzinfo=ist)))

    def test_private_fields_left_out(self):
        sent = json.loads(OrderView.json(order()))
        self.assertNotIn("user_id", sent)
        self.assertNotIn("refund_status", sent)


if __name__ == "__main__":
    unittest.main()
