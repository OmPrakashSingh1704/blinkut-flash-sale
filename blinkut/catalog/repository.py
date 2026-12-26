"""SQL for the catalog read model."""

import asyncpg

from ..common.singleton import Singleton
from .schemas import Product, ProductUpsert, StockChanged

PRODUCT_COLUMNS = "product_id, name, price_paise, available"


def to_product(row) -> Product:
    return Product(product_id=row["product_id"], name=row["name"], price=row["price_paise"] / 100,
                   price_paise=row["price_paise"], available=row["available"], in_stock=row["available"] > 0)


class CatalogRepository(metaclass=Singleton):
    async def page(self, conn, store_id: str, after: str | None, limit: int) -> list[Product]:
        """Keyset pagination on product_id: stable and cheap at any depth."""
        rows = await conn.fetch(
            f"""SELECT {PRODUCT_COLUMNS} FROM catalog.products
                 WHERE store_id = $1 AND ($2::text IS NULL OR product_id > $2)
                 ORDER BY product_id LIMIT $3""",
            store_id, after, limit,
        )
        return [to_product(r) for r in rows]

    async def get(self, conn, store_id: str, product_id: str) -> Product | None:
        row = await conn.fetchrow(
            f"SELECT {PRODUCT_COLUMNS} FROM catalog.products WHERE store_id = $1 AND product_id = $2",
            store_id, product_id,
        )
        return to_product(row) if row else None

    async def upsert_metadata(self, conn, item: ProductUpsert, default_price: int) -> Product:
        row = await conn.fetchrow(
            f"""INSERT INTO catalog.products (store_id, product_id, name, price_paise)
                VALUES ($1, $2, COALESCE($3::text, 'Product ' || $2), COALESCE($4::int, $5::int))
                ON CONFLICT (store_id, product_id) DO UPDATE
                  SET name = COALESCE($3::text, catalog.products.name),
                      price_paise = COALESCE($4::int, catalog.products.price_paise), updated_at = now()
                RETURNING {PRODUCT_COLUMNS}""",
            item.store_id, item.product_id, item.name, item.price_paise, default_price,
        )
        return to_product(row)

    async def apply_stock(self, conn: asyncpg.Connection, change: StockChanged, default_price: int) -> bool:
        """Only a newer stock_version wins, which gives per-product ordering."""
        status = await conn.execute(
            """INSERT INTO catalog.products (store_id, product_id, name, price_paise, available, stock_version)
               VALUES ($1, $2, 'Product ' || $2, $3, $4, $5)
               ON CONFLICT (store_id, product_id) DO UPDATE
                 SET available = EXCLUDED.available, stock_version = EXCLUDED.stock_version, updated_at = now()
                 WHERE catalog.products.stock_version < EXCLUDED.stock_version""",
            change.store_id, change.product_id, default_price, change.available, change.stock_version,
        )
        return status.endswith(" 1")

    async def reset_stock(self, conn: asyncpg.Connection) -> None:
        await conn.execute("UPDATE catalog.products SET available = 0, stock_version = -1")


catalog_repository = CatalogRepository()
