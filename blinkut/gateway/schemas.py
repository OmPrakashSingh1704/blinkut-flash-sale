"""Every request and response model of the public API. This file is the public
contract: the OpenAPI spec in docs/openapi/gateway.json is generated from it."""

from datetime import datetime

from pydantic import BaseModel, Field

Id = Field(min_length=1, max_length=100, coerce_numbers_to_str=True)


# ---- requests ---------------------------------------------------------------

class ReserveRequest(BaseModel):
    store_id: str = Id
    product_id: str = Id
    qty: int = Field(default=1, ge=1, le=10)
    nearest_if_sold_out: bool = Field(
        default=False, description="If the item has sold out at this store, reserve it at the nearest store "
                                   "that still has it (the response says which). Off by default.")


class CheckoutRequest(BaseModel):
    reservation_id: str = Field(min_length=1, max_length=100, examples=["res_5f0c..."])


class PaymentWebhookPayload(BaseModel):
    """Sent by the payment provider. The signature covers the raw bytes, so the
    gateway forwards the body unchanged."""

    id: str = Field(description="Event id; repeated deliveries of the same id are ignored")
    type: str = Field(description="payment.succeeded or payment.failed")
    order_id: str
    payment_id: str | None = None
    amount_paise: int | None = None


class EvalSetupRequest(BaseModel):
    store_id: str = Id
    product_id: str = Id
    stock: int = Field(ge=0, le=10_000_000)
    users: int = Field(default=1, ge=0, le=50_000)


# ---- responses --------------------------------------------------------------

class ErrorResponse(BaseModel):
    """Every error has this shape."""

    error: str = Field(description="Machine-readable code, e.g. SOLD_OUT", examples=["SOLD_OUT"])
    message: str | None = None


class ReserveResponse(BaseModel):
    reservation_id: str
    expires_at: datetime = Field(description="The hold is released automatically after this")
    qty: int
    store_id: str | None = Field(default=None, description="Only when nearest_if_sold_out moved the hold: "
                                                           "the store it is at")
    instead_of: str | None = Field(default=None, description="Only then: the store that had sold out")
    distance_km: float | None = Field(default=None, description="Only then: how far the new store is")


class NearbyStore(BaseModel):
    store_id: str
    distance_km: float
    available: int = Field(description="Units the store had a moment ago (the reserve decides)")


class SoldOutResponse(ErrorResponse):
    """409 SOLD_OUT. Lists the nearest stores that still have the item (empty if none)."""

    alternatives: list[NearbyStore] = []


class Product(BaseModel):
    product_id: str
    name: str
    price: float
    price_paise: int
    available: int = Field(description="From the read model; may trail reservations by under a second")
    in_stock: bool


class ProductPage(BaseModel):
    store_id: str
    products: list[Product]
    next_cursor: str | None = Field(description="Pass as ?cursor= for the next page; null on the last page")


class Order(BaseModel):
    id: str
    status: str = Field(description="PENDING_PAYMENT, PAID, CONFIRMED, CANCELLING or CANCELLED")
    reservation_id: str
    store_id: str
    product_id: str
    qty: int
    amount: float
    amount_paise: int
    payment_id: str | None
    failure_reason: str | None = Field(description="PAYMENT_FAILED, PAYMENT_TIMEOUT or RESERVATION_RELEASED")
    created_at: datetime
    updated_at: datetime


class WebhookAck(BaseModel):
    received: bool = True
    duplicate: bool = False


class EvalUser(BaseModel):
    id: str
    token: str = Field(description="Send as Authorization: Bearer <token>")


class EvalSetupResponse(BaseModel):
    users: list[EvalUser]
    store_id: str
    product_id: str
    stock: int
