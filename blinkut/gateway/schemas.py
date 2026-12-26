"""Every request and response model of the public API."""

from pydantic import BaseModel, Field

Id = Field(min_length=1, max_length=100, coerce_numbers_to_str=True)


class ReserveRequest(BaseModel):
    store_id: str = Id
    product_id: str = Id
    qty: int = Field(default=1, ge=1, le=10)


class EvalSetupRequest(BaseModel):
    store_id: str = Id
    product_id: str = Id
    stock: int = Field(ge=0, le=10_000_000)
    users: int = Field(default=1, ge=0, le=50_000)


class EvalUser(BaseModel):
    id: str
    token: str


class EvalSetupResponse(BaseModel):
    users: list[EvalUser]
    store_id: str
    product_id: str
    stock: int


class ErrorResponse(BaseModel):
    error: str
    message: str | None = None
