"""Every request and response model of the inventory service."""

from datetime import datetime

from pydantic import BaseModel, Field

from ..common.config import settings

Id = Field(min_length=1, max_length=100, coerce_numbers_to_str=True)


class ReserveRequest(BaseModel):
    store_id: str = Id
    product_id: str = Id
    user_id: str = Field(min_length=1, max_length=100)
    qty: int = Field(default=1, ge=1, le=settings.max_qty_per_reservation)


class ReserveResponse(BaseModel):
    reservation_id: str
    expires_at: datetime
    qty: int


class HoldRequest(BaseModel):
    user_id: str
    hold_seconds: float = Field(default=180, gt=0)


class ReleaseRequest(BaseModel):
    reason: str = "cancelled"


class SeedRequest(BaseModel):
    store_id: str = Id
    product_id: str = Id
    stock: int = Field(ge=0)


class Reservation(BaseModel):
    id: str
    store_id: str
    product_id: str
    user_id: str
    qty: int
    status: str  # HELD | CHECKOUT | CONFIRMED | RELEASED | VOID
    expires_at: datetime
    created_at: datetime
    updated_at: datetime


class StockLevel(BaseModel):
    store_id: str
    product_id: str
    total: int
    available: int
    version: int
