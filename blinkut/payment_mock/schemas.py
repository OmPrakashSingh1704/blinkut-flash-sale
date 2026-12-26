"""Every request and response model of the mock payment provider."""

from pydantic import BaseModel


class ChargeRequest(BaseModel):
    order_id: str
    amount_paise: int
    webhook_url: str


class ChargeResponse(BaseModel):
    payment_id: str
    status: str = "processing"


class RefundRequest(BaseModel):
    order_id: str
    payment_id: str | None = None


class RefundResponse(BaseModel):
    refund_id: str
    status: str = "succeeded"


class PaymentWebhook(BaseModel):
    """What the provider posts back, signed with X-Signature."""

    id: str
    type: str  # payment.succeeded | payment.failed
    order_id: str
    payment_id: str
    amount_paise: int
