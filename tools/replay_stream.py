"""Replay events from a stream, for debugging or for re-running them after a fix.

    python -m tools.replay_stream list    <stream> [filters]
    python -m tools.replay_stream dry-run <stream> --consumer NAME [filters] [--reprocess]
    python -m tools.replay_stream apply   <stream> --consumer NAME [filters] [--reprocess] [--with-side-effects]

Modes
  list      Print the matching events. Changes nothing.
  dry-run   Run the consumer's database changes for each event inside one
            transaction, report what would change, then roll everything back.
            Side effects (cache invalidation, notifications) never run.
  apply     Re-apply the events for real, one transaction each. Side effects are
            skipped unless --with-side-effects is given.

Streams and consumers
  inventory.events   catalog
  checkout.events    notifier

Filters
  --from / --to       ISO time (2026-12-27T20:03:00+05:30; UTC if no offset),
                      epoch milliseconds, or a Redis stream id (1766845380000-0)
  --type              event type, e.g. inventory.reserved
  --key               ordering key, e.g. store_1:prod_9 or an order id
  --correlation-id    every event caused by one request
  --event-id          a single event
  --limit             stop after this many matches (default 1000)

Other options
  --source redis|outbox   Read the Redis stream (default) or the Postgres outbox,
                          the permanent log, for events Redis has trimmed.
  --reprocess             Include events the consumer already processed. Without
                          it they are reported as "already processed" and skipped.
  --json                  Print each matching event as one JSON line.

The production consumer group's position is never touched: events are read
directly, not through the group.
"""

import argparse
import asyncio
import json
import re
import sys
from collections.abc import AsyncIterator
from datetime import datetime, timezone

from pydantic import BaseModel

from blinkut.catalog.service import catalog_projector
from blinkut.common.consumer import StreamConsumer
from blinkut.common.db import db
from blinkut.common.events import CHECKOUT_STREAM, INVENTORY_STREAM, UnsupportedEventVersion, check_version
from blinkut.common.redisx import redis
from blinkut.common.singleton import Singleton
from blinkut.notifier.service import order_notifier

CONSUMERS: dict[str, StreamConsumer] = {"catalog": catalog_projector, "notifier": order_notifier}
OUTBOX_SCHEMA = {INVENTORY_STREAM: "inventory", CHECKOUT_STREAM: "checkout"}
BATCH = 1000
STREAM_ID = re.compile(r"\d+-\d+")


class Bound(BaseModel):
    """One end of the range: a Redis stream id, or a time in epoch milliseconds."""

    stream_id: str | None = None
    ms: int | None = None

    @classmethod
    def parse(cls, text: str | None) -> "Bound | None":
        if not text:
            return None
        if STREAM_ID.fullmatch(text):
            return cls(stream_id=text, ms=int(text.split("-")[0]))
        if text.isdigit():
            return cls(ms=int(text))
        moment = datetime.fromisoformat(text)
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=timezone.utc)
        return cls(ms=int(moment.timestamp() * 1000))

    def redis_start(self) -> str:
        return self.stream_id or f"{self.ms}-0"

    def redis_end(self) -> str:
        return self.stream_id or str(self.ms)  # a bare ms end includes every entry in that millisecond


class ReplayFilter(BaseModel):
    start: Bound | None = None
    end: Bound | None = None
    type: str | None = None
    key: str | None = None
    correlation_id: str | None = None
    event_id: str | None = None
    limit: int = 1000

    def matches(self, event: dict) -> bool:
        return ((self.type is None or event.get("type") == self.type)
                and (self.key is None or event.get("key") == self.key)
                and (self.correlation_id is None or event.get("correlation_id") == self.correlation_id)
                and (self.event_id is None or event.get("event_id") == self.event_id))


class ReplayItem(BaseModel):
    position: str  # stream id, or outbox row id
    event: dict


class ReplayOutcome(BaseModel):
    position: str
    event_id: str
    type: str
    result: str  # changed | no change | already processed | error: ...


class RedisStreamSource(metaclass=Singleton):
    async def read(self, stream: str, flt: ReplayFilter) -> AsyncIterator[ReplayItem]:
        start = flt.start.redis_start() if flt.start else "-"
        end = flt.end.redis_end() if flt.end else "+"
        while True:
            entries = await redis.client.xrange(stream, min=start, max=end, count=BATCH)
            for msg_id, fields in entries:
                try:
                    yield ReplayItem(position=msg_id, event=json.loads(fields.get("event", "")))
                except ValueError:
                    print(f"{msg_id}  (unparseable entry skipped)", file=sys.stderr)
            if len(entries) < BATCH:
                return
            start = f"({entries[-1][0]}"  # exclusive: continue after the last id


class OutboxSource(metaclass=Singleton):
    async def read(self, stream: str, flt: ReplayFilter) -> AsyncIterator[ReplayItem]:
        schema = OUTBOX_SCHEMA.get(stream)
        if schema is None:
            raise SystemExit(f"no outbox for stream {stream}")
        start_ms = flt.start.ms if flt.start else None
        end_ms = flt.end.ms if flt.end else None
        last_id = 0
        while True:
            rows = await db.pool.fetch(
                f"""SELECT id, payload FROM {schema}.outbox
                     WHERE stream = $1 AND id > $2
                       AND ($3::bigint IS NULL OR created_at >= to_timestamp($3::bigint / 1000.0))
                       AND ($4::bigint IS NULL OR created_at < to_timestamp(($4::bigint + 1) / 1000.0))
                     ORDER BY id LIMIT $5""",
                stream, last_id, start_ms, end_ms, BATCH,
            )
            for r in rows:
                yield ReplayItem(position=f"outbox:{r['id']}", event=r["payload"])
            if len(rows) < BATCH:
                return
            last_id = rows[-1]["id"]


class StreamReplayer(metaclass=Singleton):
    async def matching(self, stream: str, flt: ReplayFilter, source: str) -> AsyncIterator[ReplayItem]:
        reader = OutboxSource() if source == "outbox" else RedisStreamSource()
        found = 0
        async for item in reader.read(stream, flt):
            if flt.matches(item.event):
                yield item
                found += 1
                if found >= flt.limit:
                    return

    async def dry_run(self, consumer: StreamConsumer, items: list[ReplayItem],
                      reprocess: bool) -> list[ReplayOutcome]:
        """Everything runs in one transaction that is always rolled back, so later
        events see the effects of earlier ones, exactly as a real replay would."""
        outcomes = []
        async with db.pool.acquire() as conn:
            outer = conn.transaction()
            await outer.start()
            try:
                for item in items:
                    if not reprocess and await consumer.already_processed(conn, item.event["event_id"]):
                        outcomes.append(self._outcome(item, "already processed"))
                        continue
                    try:
                        check_version(item.event)
                    except UnsupportedEventVersion as err:
                        outcomes.append(self._outcome(item, f"error: {err}"))
                        continue
                    step = conn.transaction()  # savepoint: one failing event doesn't abort the rest
                    await step.start()
                    try:
                        changed = await consumer.apply(conn, item.event)
                        await step.commit()
                        outcomes.append(self._outcome(item, "would change" if changed else "no change"))
                    except Exception as err:
                        await step.rollback()
                        outcomes.append(self._outcome(item, f"error: {err}"))
            finally:
                await outer.rollback()
        return outcomes

    async def apply(self, consumer: StreamConsumer, items: list[ReplayItem], reprocess: bool,
                    side_effects: bool) -> list[ReplayOutcome]:
        outcomes = []
        for item in items:
            try:
                changed = await consumer.handle(item.event, dedupe=not reprocess, side_effects=side_effects)
                result = "already processed" if changed is None else "changed" if changed else "no change"
            except Exception as err:
                result = f"error: {err}"
            outcomes.append(self._outcome(item, result))
        return outcomes

    @staticmethod
    def _outcome(item: ReplayItem, result: str) -> ReplayOutcome:
        return ReplayOutcome(position=item.position, event_id=item.event.get("event_id", "?"),
                             type=item.event.get("type", "?"), result=result)


stream_replayer = StreamReplayer()


def describe(item: ReplayItem) -> str:
    e = item.event
    return (f"{item.position}  {e.get('occurred_at', '?')}  {e.get('type', '?'):<22} "
            f"key={e.get('key')}  cid={e.get('correlation_id')}")


def parse_args(argv: list[str]) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="python -m tools.replay_stream", description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("mode", choices=["list", "dry-run", "apply"])
    p.add_argument("stream", choices=sorted(OUTBOX_SCHEMA))
    p.add_argument("--consumer", choices=sorted(CONSUMERS))
    p.add_argument("--source", choices=["redis", "outbox"], default="redis")
    p.add_argument("--from", dest="start")
    p.add_argument("--to", dest="end")
    p.add_argument("--type")
    p.add_argument("--key")
    p.add_argument("--correlation-id")
    p.add_argument("--event-id")
    p.add_argument("--limit", type=int, default=1000)
    p.add_argument("--reprocess", action="store_true")
    p.add_argument("--with-side-effects", action="store_true")
    p.add_argument("--json", action="store_true")
    args = p.parse_args(argv)
    if args.mode != "list":
        if not args.consumer:
            p.error(f"{args.mode} needs --consumer")
        if CONSUMERS[args.consumer].stream != args.stream:
            p.error(f"consumer {args.consumer} reads {CONSUMERS[args.consumer].stream}, not {args.stream}")
    return args


async def main(argv: list[str]) -> int:
    args = parse_args(argv)
    flt = ReplayFilter(start=Bound.parse(args.start), end=Bound.parse(args.end), type=args.type, key=args.key,
                       correlation_id=args.correlation_id, event_id=args.event_id, limit=args.limit)
    needs_db = args.source == "outbox" or args.mode != "list"
    if needs_db:
        await db.connect()
    try:
        items = [item async for item in stream_replayer.matching(args.stream, flt, args.source)]
        if args.mode == "list":
            for item in items:
                print(json.dumps(item.event) if args.json else describe(item))
            print(f"{len(items)} matching events", file=sys.stderr)
            return 0

        consumer = CONSUMERS[args.consumer]
        if args.mode == "dry-run":
            outcomes = await stream_replayer.dry_run(consumer, items, args.reprocess)
        else:
            outcomes = await stream_replayer.apply(consumer, items, args.reprocess, args.with_side_effects)
        for o in outcomes:
            print(f"{o.position}  {o.type:<22} {o.event_id}  {o.result}")
        counts: dict[str, int] = {}
        for o in outcomes:
            label = "error" if o.result.startswith("error") else o.result
            counts[label] = counts.get(label, 0) + 1
        summary = ", ".join(f"{n} {label}" for label, n in sorted(counts.items())) or "nothing matched"
        note = " (rolled back)" if args.mode == "dry-run" else ""
        print(f"{args.mode}{note}: {summary}", file=sys.stderr)
        return 1 if "error" in counts else 0
    finally:
        await redis.close()
        if needs_db:
            await db.close()


if __name__ == "__main__":
    sys.exit(asyncio.run(main(sys.argv[1:])))
