"""Every request and response model of the checkout service."""

from datetime import datetime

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
