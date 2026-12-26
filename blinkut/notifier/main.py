import asyncio
import os

os.environ.setdefault("SERVICE_NAME", "notifier")

from ..common.db import db  # noqa: E402
from .service import order_notifier  # noqa: E402


async def main() -> None:
    await db.connect()
    try:
        await order_notifier.run()
    finally:
        await db.close()


if __name__ == "__main__":
    asyncio.run(main())
