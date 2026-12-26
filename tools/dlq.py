"""Dead-letter queue tool.

    python -m tools.dlq list inventory.events
    python -m tools.dlq replay inventory.events        # all
    python -m tools.dlq replay inventory.events <id>   # one
"""

import asyncio
import sys

from blinkut.common.redisx import redis


async def main(args: list[str]) -> None:
    if len(args) < 2 or args[0] not in ("list", "replay"):
        print(__doc__)
        return
    command, stream, only = args[0], args[1], args[2] if len(args) > 2 else None
    entries = await redis.client.xrange(f"dlq:{stream}", min=only or "-", max=only or "+")
    for msg_id, fields in entries:
        if command == "list":
            print(msg_id, fields.get("group"), fields.get("reason"), fields.get("event", "")[:200])
        else:
            await redis.client.xadd(stream, {"event": fields["event"]})
            await redis.client.xdel(f"dlq:{stream}", msg_id)
            print(f"replayed {msg_id}")
    if not entries:
        print("dead-letter queue is empty")
    await redis.close()


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1:]))
