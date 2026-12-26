"""SQL for the inventory schema. Every method runs on the connection it is given,
so the service decides the transaction boundaries."""

from datetime import datetime

import asyncpg

from ..common.singleton import Singleton
from .schemas import Reservation, StockLevel

STOCK_COLUMNS = "store_id, product_id, total, available, version"


class InventoryRepository(metaclass=Singleton):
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

    async def check_stock(self, conn) -> tuple[int, int]:
        """(rows with available outside 0..total, all rows). The CHECK constraint should
        keep the first at 0: this is an independent check of that, for the oversell alert."""
        row = await conn.fetchrow(
            "SELECT count(*) FILTER (WHERE available < 0 OR available > total) AS bad, count(*) AS n "
            "FROM inventory.stock")
        return row["bad"], row["n"]

    async def item_exists(self, conn: asyncpg.Connection, store_id: str, product_id: str) -> bool:
        return bool(await conn.fetchval("SELECT 1 FROM inventory.stock WHERE store_id = $1 AND product_id = $2",
                                        store_id, product_id))

    async def available(self, conn: asyncpg.Connection, store_id: str, product_id: str) -> int | None:
        return await conn.fetchval("SELECT available FROM inventory.stock WHERE store_id = $1 AND product_id = $2",
                                   store_id, product_id)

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

    async def reserve(self, conn, reservation_id: str, store_id: str, product_id: str, user_id: str, qty: int,
                      ttl_seconds: float, envelope: dict, stream: str) -> tuple[StockLevel, str, datetime] | None:
        """Zero oversell in one statement (one round trip, one transaction): the conditional
        decrement (the check and the decrement are one UPDATE; Postgres serializes buyers on
        the row lock, and a CHECK constraint keeps available >= 0), the hold, and its
        inventory.reserved event (`envelope`: the event without
        its data, which is built from the updated stock row). The stock row stays locked only
        for this statement and its commit. None, and nothing written, if not enough is left."""
        row = await conn.fetchrow(
            f"""WITH s AS (
                  UPDATE inventory.stock SET available = available - $3, version = version + 1, updated_at = now()
                   WHERE store_id = $1 AND product_id = $2 AND available >= $3
                   RETURNING {STOCK_COLUMNS}
                ), r AS (
                  INSERT INTO inventory.reservations (id, store_id, product_id, user_id, qty, status, expires_at)
                  SELECT $4, s.store_id, s.product_id, $5, $3, 'HELD', now() + make_interval(secs => $6) FROM s
                  RETURNING id, expires_at
                ), e AS (
                  INSERT INTO inventory.outbox (event_id, stream, type, key, payload)
                  SELECT $7::uuid, $8, $9, $10, $11::jsonb || jsonb_build_object('data', jsonb_build_object(
                           'store_id', s.store_id, 'product_id', s.product_id, 'available', s.available,
                           'total', s.total, 'stock_version', s.version, 'reservation_id', r.id, 'qty', $3::int))
                    FROM s, r
                )
                SELECT s.*, r.id AS reservation_id, r.expires_at FROM s, r""",
            store_id, product_id, qty, reservation_id, user_id, float(ttl_seconds),
            envelope["event_id"], stream, envelope["type"], envelope["key"], envelope,
        )
        if row is None:
            return None
        stock = StockLevel(**{k: row[k] for k in ("store_id", "product_id", "total", "available", "version")})
        return stock, row["reservation_id"], row["expires_at"]

    async def confirm(self, conn, reservation_id: str, envelope: dict, stream: str) -> Reservation | None:
        """Marks an open hold CONFIRMED and writes its inventory.confirmed event, in one
        statement. None, and nothing written, if the hold wasn't open."""
        row = await conn.fetchrow(
            """WITH r AS (
                 UPDATE inventory.reservations SET status = 'CONFIRMED', updated_at = now()
                  WHERE id = $1 AND status IN ('HELD', 'CHECKOUT') RETURNING *
               ), e AS (
                 INSERT INTO inventory.outbox (event_id, stream, type, key, payload)
                 SELECT $2::uuid, $3, $4, r.store_id || ':' || r.product_id,
                        $5::jsonb || jsonb_build_object(
                          'key', r.store_id || ':' || r.product_id,
                          'data', jsonb_build_object('reservation_id', r.id, 'store_id', r.store_id,
                                                     'product_id', r.product_id, 'qty', r.qty))
                   FROM r
               )
               SELECT * FROM r""",
            reservation_id, envelope["event_id"], stream, envelope["type"], envelope,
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
