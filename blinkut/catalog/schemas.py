"""Every request and response model of the catalog service."""

from pydantic import BaseModel, Field

Id = Field(min_length=1, max_length=100, coerce_numbers_to_str=True)


class Product(BaseModel):
    product_id: str
    name: str
    price: float
    price_paise: int
    available: int
    in_stock: bool


class ProductPage(BaseModel):
    store_id: str
    products: list[Product]
    next_cursor: str | None = Field(description="Pass as ?cursor= to get the next page; null on the last page")


class ProductUpsert(BaseModel):
    store_id: str = Id
    product_id: str = Id
    name: str | None = None
    price_paise: int | None = Field(default=None, ge=0)


class StockChanged(BaseModel):
    """The data of an inventory.stock_set / reserved / released event."""

    store_id: str
    product_id: str
    available: int
    stock_version: int
