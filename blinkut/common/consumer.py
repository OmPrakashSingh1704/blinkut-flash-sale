"""Consumer groups on Redis Streams with retries and a dead-letter queue."""

import asyncio
import json
import os
import socket

import asyncpg

from .config import settings
from .db import db
from .events import UnsupportedEventVersion, check_version
from .log import correlation_id, log
from .metrics import metrics
from .redisx import redis
from .singleton import Singleton


class StreamConsumer(metaclass=Singleton):
    """Base class. A subclass sets `stream`, `group` and `schema` and implements:

    - `apply(conn, event)`: the database changes only, on the given connection.
      Returns True if anything changed.
    - `after_commit(event, changed)`: side effects outside the database (cache
      invalidation, notifications). Runs only after the transaction commits.
    - or `after_batch(events)`: the same, once per committed batch, for side effects
      that are cheaper done once (the catalog's). Events that arrive one at a time
      come through it too, as a batch of one; by default it calls after_commit.

    Keeping the two apart is what lets tools.replay_stream dry-run a handler inside
    a rolled-back transaction without touching the outside world.

    At-least-once delivery: a failed event stays pending and is retried; after
    MAX_DELIVERIES attempts it moves to "dlq:<stream>" so one bad event can't
    block the rest.

    Events are applied in batches: everything one read returns goes into one
    transaction, so a batch costs one commit instead of one per event. If any event
    in it fails, the batch rolls back and its events are applied one by one, so the
    failure stays with the one event that caused it."""

    stream: str
    group: str
    schema: str

    def __init__(self) -> None:
        self.name = f"{socket.gethostname()}-{os.getpid()}"

    async def apply(self, conn: asyncpg.Connection, event: dict) -> bool:
        raise NotImplementedError

    async def after_commit(self, event: dict, changed: bool) -> None:
        """Override for side effects outside the database."""

    async def after_batch(self, changed: list[dict]) -> None:
        """Side effects for a committed batch: the events that changed something, in the
        order applied. By default after_commit for each; override to do work once per batch
        (the catalog bumps each store's page version once, not once per event)."""
        for event in changed:
            token = correlation_id.set(event.get("correlation_id") or event.get("event_id"))
            try:
                await self.after_commit(event, True)
            except Exception as err:  # the change is committed; a side effect is best effort
                log.warning("after-commit step failed", stream=self.stream, group=self.group,
                            event_id=event.get("event_id"), error=str(err))
            finally:
                correlation_id.reset(token)

    async def handle(self, event: dict, *, dedupe: bool = True, side_effects: bool = True) -> bool | None:
        """Applies one event. Returns None if it was already processed (and skipped),
        otherwise whether it changed anything."""
        check_version(event)
        async with db.transaction() as conn:
            if dedupe and not await self.first_time(conn, event["event_id"]):
                return None
            changed = await self.apply(conn, event)
        if side_effects and changed:
            # The same hook as a batch (of one), so a consumer that overrides after_batch
            # gets every event, whichever way it arrived.
            await self.after_batch([event])
        return changed

    async def first_time(self, conn: asyncpg.Connection, event_id: str) -> bool:
        """Marks the event handled inside the caller's transaction. False means it was handled before."""
        status = await conn.execute(
            f"INSERT INTO {self.schema}.processed_events (consumer, event_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
            self.group, event_id,
        )
        return status.endswith(" 1")

    async def already_processed(self, conn: asyncpg.Connection, event_id: str) -> bool:
        """Read-only check, for dry runs."""
        return bool(await conn.fetchval(
            f"SELECT 1 FROM {self.schema}.processed_events WHERE consumer = $1 AND event_id = $2",
            self.group, event_id,
        ))

    async def _to_dlq(self, msg_id: str, raw: str, reason: str) -> None:
        await redis.client.xadd(f"dlq:{self.stream}",
                                {"event": raw, "group": self.group, "source_id": msg_id, "reason": reason})
        await redis.client.xack(self.stream, self.group, msg_id)
        metrics.consumed.labels(self.stream, self.group, "dead_lettered").inc()
        log.error("event moved to dead-letter queue", stream=self.stream, group=self.group,
                  source_id=msg_id, reason=reason)

    async def _process(self, msg_id: str, fields: dict) -> None:
        raw = fields.get("event", "")
        try:
            event = json.loads(raw)
        except ValueError:
            await self._to_dlq(msg_id, raw, "unparseable")
            return
        token = correlation_id.set(event.get("correlation_id") or event.get("event_id"))
        try:
            await self.handle(event)
            await redis.client.xack(self.stream, self.group, msg_id)
            metrics.consumed.labels(self.stream, self.group, "ok").inc()
        except UnsupportedEventVersion as err:
            await self._to_dlq(msg_id, raw, str(err))  # retrying won't help; replay once a consumer supports it
        except Exception as err:
            metrics.consumed.labels(self.stream, self.group, "error").inc()
            log.warning("event handler failed, will retry", stream=self.stream, group=self.group,
                        event_id=event.get("event_id"), type=event.get("type"), error=str(err))
        finally:
            correlation_id.reset(token)

    async def _process_batch(self, entries: list) -> None:
        if len(entries) == 1:
            await self._process(*entries[0])
            return
        batch = []
        for msg_id, fields in entries:
            try:
                event = json.loads(fields.get("event", ""))
                check_version(event)
            except (ValueError, UnsupportedEventVersion):
                await self._process(msg_id, fields)  # dead-letters it, as before
                continue
            batch.append((msg_id, fields, event))
        if not batch:
            return
        # Apply in key order (the row each event changes, e.g. "<store>:<product>"), so
        # consumers running on several servers lock rows in the same order and can't
        # deadlock. The sort is stable: one key's events keep their stream order.
        batch.sort(key=lambda item: str(item[2].get("key", "")))
        applied = []  # (msg_id, event, changed); changed is None for a repeat
        try:
            async with db.transaction() as conn:
                for msg_id, _, event in batch:
                    first = await self.first_time(conn, event["event_id"])
                    applied.append((msg_id, event, await self.apply(conn, event) if first else None))
        except Exception as err:
            log.warning("batch failed, applying its events one by one", stream=self.stream, group=self.group,
                        size=len(batch), error=str(err))
            for msg_id, fields, _ in batch:
                await self._process(msg_id, fields)
            return
        await self.after_batch([event for _, event, changed in applied if changed])
        await redis.client.xack(self.stream, self.group, *[msg_id for msg_id, _, _ in applied])
        metrics.consumed.labels(self.stream, self.group, "ok").inc(len(applied))

    async def _retry_pending(self) -> None:
        pending = await redis.client.xpending_range(self.stream, self.group, min="-", max="+",
                                                    count=100, idle=settings.retry_idle_ms)
        for entry in pending:
            msg_id = entry["message_id"]
            claimed = await redis.client.xclaim(self.stream, self.group, self.name, settings.retry_idle_ms, [msg_id])
            if not claimed:
                continue
            _, fields = claimed[0]
            if entry["times_delivered"] >= settings.max_deliveries:
                await self._to_dlq(msg_id, fields.get("event", ""), f"failed {entry['times_delivered']} times")
            else:
                await self._process(msg_id, fields)

    async def run(self) -> None:
        conn = redis.blocking_connection()
        while True:
            try:
                await conn.xgroup_create(self.stream, self.group, id="0", mkstream=True)
                break
            except Exception as err:
                if "BUSYGROUP" in str(err):
                    break
                log.warning("cannot create consumer group, retrying", stream=self.stream, error=str(err))
                await asyncio.sleep(2)

        log.info("consumer started", stream=self.stream, group=self.group, consumer=self.name)
        loop = asyncio.get_running_loop()
        last_retry = 0.0
        try:
            while True:
                try:
                    result = await conn.xreadgroup(self.group, self.name, {self.stream: ">"}, count=100, block=1_000)
                    for _, entries in result or []:
                        await self._process_batch(entries)
                    if loop.time() - last_retry > settings.retry_idle_ms / 1000:
                        last_retry = loop.time()
                        await self._retry_pending()
                except asyncio.CancelledError:
                    raise
                except Exception as err:
                    log.warning("consumer loop error", stream=self.stream, group=self.group, error=str(err))
                    await asyncio.sleep(1)
        finally:
            await conn.aclose()
