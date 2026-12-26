"""Every request and response model of the checkout service."""

from datetime import datetime

import orjson
from pydantic import BaseModel, Field


class CheckoutRequest(BaseModel):
    reservation_id: str = Field(min_length=1, max_length=100)


class Order(BaseModel):
    id: str
    status: str  # PENDING_PAYMENT | PAID | CONFIRMED | CANCELLING | CANCELLED
    user_id: str = Field(exclude=True)
    reservation_id: str
    store_id: str
    product_id: str
    qty: int
    amount_paise: int
    payment_id: str | None
    refund_status: str = Field(exclude=True)
    failure_reason: str | None
    created_at: datetime
    updated_at: datetime

    @property
    def amount(self) -> float:
        return self.amount_paise / 100


class OrderView(BaseModel):
    """What clients see."""

    id: str
    status: str
    reservation_id: str
    store_id: str
    product_id: str
    qty: int
    amount: float
    amount_paise: int
    payment_id: str | None
    failure_reason: str | None
    created_at: datetime
    updated_at: datetime

    @classmethod
    def of(cls, order: Order) -> "OrderView":
        return cls(**order.model_dump(), amount=order.amount)

    @staticmethod
    def json(order: Order) -> bytes:
        """The same JSON as OrderView.of(order).model_dump_json(), built straight from the
        order (one step, not order -> dict -> OrderView -> dict -> JSON): every checkout
        returns one of these."""
        return orjson.dumps({
            "id": order.id, "status": order.status, "reservation_id": order.reservation_id,
            "store_id": order.store_id, "product_id": order.product_id, "qty": order.qty,
            "amount": order.amount, "amount_paise": order.amount_paise, "payment_id": order.payment_id,
            "failure_reason": order.failure_reason, "created_at": order.created_at, "updated_at": order.updated_at,
        }, option=orjson.OPT_UTC_Z)


class HeldReservation(BaseModel):
    """Inventory's answer when checkout claims a hold."""

    id: str
    store_id: str
    product_id: str
    user_id: str
    qty: int
    status: str


class PaymentEvent(BaseModel):
    """A webhook from the payment provider, normalized. Providers differ, so the
    service reads several common field names (see CheckoutService.parse_webhook)."""

    event_id: str
    order_id: str
    outcome: str  # succeeded | failed
    payment_id: str | None = None


class WebhookAck(BaseModel):
    received: bool = True
    duplicate: bool = False


class ChargeResult(BaseModel):
    payment_id: str
    status: str
