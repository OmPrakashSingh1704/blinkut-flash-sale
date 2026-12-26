"""Transactional outbox. The event is written in the same transaction as the state
change, and a relay publishes it to Redis Streams afterwards: no dual writes.
Delivery is at least once, so every consumer is idempotent."""

import asyncio

import asyncpg

from .config import settings
from .db import db
from .log import log
from .metrics import metrics
from .redisx import redis
from .singleton import Singleton


class Outbox(metaclass=Singleton):
    async def enqueue(self, conn: asyncpg.Connection, schema: str, stream: str, event: dict) -> None:
        await conn.execute(
            f"INSERT INTO {schema}.outbox (event_id, stream, type, key, payload) VALUES ($1, $2, $3, $4, $5)",
            event["event_id"], stream, event["type"], event["key"], event,
        )

    async def relay_once(self, schema: str) -> int:
        async with db.transaction() as conn:
            rows = await conn.fetch(
                # payload::text: Postgres's own JSON text, sent as is (no decode and re-encode here)
                f"""SELECT id, stream, payload::text AS payload FROM {schema}.outbox
                     WHERE published_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED""",
                settings.outbox_batch,
            )
            if not rows:
                return 0
            pipe = redis.client.pipeline(transaction=False)
            for r in rows:
                pipe.xadd(r["stream"], {"event": r["payload"]},
                          maxlen=settings.stream_maxlen, approximate=True)
            await pipe.execute()
            await conn.execute(f"UPDATE {schema}.outbox SET published_at = now() WHERE id = ANY($1::bigint[])",
                               [r["id"] for r in rows])
        metrics.outbox_published.labels(schema).inc(len(rows))
        return len(rows)

    async def run_relay(self, schema: str) -> None:
        while True:
            try:
                published = await self.relay_once(schema)
                full = published == settings.outbox_batch
                await asyncio.sleep(0 if full else 0.01 if published else 0.1)
            except asyncio.CancelledError:
                raise
            except Exception as err:  # broker or database down: keep the events, retry later
                log.warning("outbox relay failed, will retry", schema=schema, error=str(err))
                await asyncio.sleep(1)


outbox = Outbox()
