"""Sold-out flag for one item, shared by inventory (which sets and clears it) and
the gateway (which answers repeat reserves from it without calling inventory).

Set when a reserve fails for lack of stock, for one second; cleared the moment
units come back. A stale flag can cause a false "sold out" for at most a second;
it can never cause an oversell, because only Postgres decides a reservation."""

from .jitter import jitter
from .redisx import redis
from .singleton import Singleton


class SoldOutFlag(metaclass=Singleton):
    TTL_MS = 1_000

    @staticmethod
    def key(store_id: str, product_id: str) -> str:
        return f"soldout:{store_id}:{product_id}"

    async def is_set(self, store_id: str, product_id: str) -> bool:
        try:
            return bool(await redis.client.exists(self.key(store_id, product_id)))
        except Exception:
            return False  # Redis down: ask inventory, which asks Postgres

    async def set(self, store_id: str, product_id: str) -> None:
        try:
            await redis.client.set(self.key(store_id, product_id), "1", px=jitter(self.TTL_MS))
        except Exception:
            pass

    async def clear(self, store_id: str, product_id: str) -> None:
        try:
            await redis.client.delete(self.key(store_id, product_id))
        except Exception:
            pass


sold_out_flag = SoldOutFlag()
