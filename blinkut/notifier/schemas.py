"""Every model of the notification worker."""

from pydantic import BaseModel


class OrderEventData(BaseModel):
    """The data carried by every checkout.events event."""

    order_id: str
    user_id: str
    reservation_id: str
    store_id: str
    product_id: str
    qty: int
    amount_paise: int
    status: str
    failure_reason: str | None = None


class Notification(BaseModel):
    event_id: str
    order_id: str
    user_id: str
    kind: str
    text: str
