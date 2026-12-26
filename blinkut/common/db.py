import json
from contextlib import asynccontextmanager

import asyncpg

from .config import settings
from .singleton import Singleton


class Database(metaclass=Singleton):
    """The one Postgres connection pool for this process."""

    def __init__(self) -> None:
        self._pool: asyncpg.Pool | None = None

    @staticmethod
    async def _init_connection(conn: asyncpg.Connection) -> None:
        await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")

    async def connect(self, dsn: str | None = None) -> None:
        if self._pool is None:
            self._pool = await asyncpg.create_pool(
                dsn or settings.database_url,
                min_size=1,
                max_size=settings.pg_pool_max,
                command_timeout=settings.pg_command_timeout_s,
                init=self._init_connection,
            )

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    @property
    def pool(self) -> asyncpg.Pool:
        if self._pool is None:
            raise RuntimeError("database not connected")
        return self._pool

    @asynccontextmanager
    async def transaction(self):
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                yield conn


db = Database()
