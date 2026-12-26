"""SQL for the inventory schema. Every method runs on the connection it is given,
so the service decides the transaction boundaries."""

import asyncpg

from ..common.singleton import Singleton
from .schemas import Reservation, StockLevel

STOCK_COLUMNS = "store_id, product_id, total, available, version"


class InventoryRepository(metaclass=Singleton):
    async def take_stock(self, conn: asyncpg.Connection, store_id: str, product_id: str, qty: int) -> StockLevel | None:
        """Zero oversell: the check and the decrement are one conditional UPDATE.
        Postgres serializes concurrent buyers on the row lock, so `available` can
        never go below zero. A CHECK constraint backs this up."""
        row = await conn.fetchrow(
            f"""UPDATE inventory.stock SET available = available - $3, version = version + 1, updated_at = now()
                 WHERE store_id = $1 AND product_id = $2 AND available >= $3
                 RETURNING {STOCK_COLUMNS}""",
            store_id, product_id, qty,
        )
        return StockLevel(**row) if row else None

    async def return_stock(self, conn: asyncpg.Connection, store_id: str, product_id: str, qty: int) -> StockLevel | None:
        row = await conn.fetchrow(
            f"""UPDATE inventory.stock SET available = available + $3, version = version + 1, updated_at = now()
                 WHERE store_id = $1 AND product_id = $2 RETURNING {STOCK_COLUMNS}""",
            store_id, product_id, qty,
        )
        return StockLevel(**row) if row else None

    async def set_stock(self, conn: asyncpg.Connection, store_id: str, product_id: str, stock: int) -> StockLevel:
        row = await conn.fetchrow(
            f"""INSERT INTO inventory.stock (store_id, product_id, total, available, version) VALUES ($1, $2, $3, $3, 1)
                ON CONFLICT (store_id, product_id) DO UPDATE
                  SET total = $3, available = $3, version = inventory.stock.version + 1, updated_at = now()
                RETURNING {STOCK_COLUMNS}""",
            store_id, product_id, stock,
        )
        return StockLevel(**row)

    async def item_exists(self, conn: asyncpg.Connection, store_id: str, product_id: str) -> bool:
        return bool(await conn.fetchval("SELECT 1 FROM inventory.stock WHERE store_id = $1 AND product_id = $2",
                                        store_id, product_id))

    async def available(self, conn: asyncpg.Connection, store_id: str, product_id: str) -> int | None:
        return await conn.fetchval("SELECT available FROM inventory.stock WHERE store_id = $1 AND product_id = $2",
                                   store_id, product_id)

    async def create_reservation(self, conn: asyncpg.Connection, reservation_id: str, store_id: str, product_id: str,
                                 user_id: str, qty: int, ttl_seconds: float) -> Reservation:
        row = await conn.fetchrow(
            """INSERT INTO inventory.reservations (id, store_id, product_id, user_id, qty, status, expires_at)
               VALUES ($1, $2, $3, $4, $5, 'HELD', now() + make_interval(secs => $6))
               RETURNING *""",
            reservation_id, store_id, product_id, user_id, qty, float(ttl_seconds),
        )
        return Reservation(**row)

    async def get(self, conn: asyncpg.Connection, reservation_id: str) -> Reservation | None:
        row = await conn.fetchrow("SELECT * FROM inventory.reservations WHERE id = $1", reservation_id)
        return Reservation(**row) if row else None

    async def mark_checkout(self, conn: asyncpg.Connection, reservation_id: str, user_id: str,
                            hold_seconds: float) -> Reservation | None:
        row = await conn.fetchrow(
            """UPDATE inventory.reservations
                  SET status = 'CHECKOUT', expires_at = now() + make_interval(secs => $3), updated_at = now()
                WHERE id = $1 AND user_id = $2 AND status = 'HELD' AND expires_at > now()
                RETURNING *""",
            reservation_id, user_id, float(hold_seconds),
        )
        return Reservation(**row) if row else None

    async def mark_open_as(self, conn: asyncpg.Connection, reservation_id: str, status: str) -> Reservation | None:
        """Moves a HELD or CHECKOUT reservation to `status`. None if it wasn't open."""
        row = await conn.fetchrow(
            """UPDATE inventory.reservations SET status = $2, updated_at = now()
                WHERE id = $1 AND status IN ('HELD', 'CHECKOUT') RETURNING *""",
            reservation_id, status,
        )
        return Reservation(**row) if row else None

    async def expire_batch(self, conn: asyncpg.Connection, limit: int) -> list[Reservation]:
        rows = await conn.fetch(
            """UPDATE inventory.reservations SET status = 'RELEASED', updated_at = now()
                WHERE id IN (SELECT id FROM inventory.reservations
                              WHERE status IN ('HELD', 'CHECKOUT') AND expires_at < now()
                              ORDER BY expires_at LIMIT $1 FOR UPDATE SKIP LOCKED)
                RETURNING *""",
            limit,
        )
        return [Reservation(**r) for r in rows]

    async def void_open(self, conn: asyncpg.Connection, store_id: str, product_id: str) -> None:
        await conn.execute(
            """UPDATE inventory.reservations SET status = 'VOID', updated_at = now()
                WHERE store_id = $1 AND product_id = $2 AND status IN ('HELD', 'CHECKOUT')""",
            store_id, product_id,
        )


inventory_repository = InventoryRepository()
