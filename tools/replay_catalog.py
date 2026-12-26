"""Rebuilds the catalog read model by replaying every inventory event from the
inventory outbox, which is the durable event log.  python -m tools.replay_catalog"""

import asyncio

from blinkut.catalog.service import catalog_service
from blinkut.common.db import db


async def inventory_events(conn):
    last_id = 0
    while True:
        rows = await conn.fetch("SELECT id, payload FROM inventory.outbox WHERE id > $1 ORDER BY id LIMIT 5000", last_id)
        if not rows:
            return
        for r in rows:
            yield r["payload"]
        last_id = rows[-1]["id"]


async def main() -> None:
    await db.connect()
    try:
        applied = await catalog_service.rebuild(inventory_events)
        print(f"replay finished; {applied} events changed the read model")
    finally:
        await db.close()


if __name__ == "__main__":
    asyncio.run(main())
