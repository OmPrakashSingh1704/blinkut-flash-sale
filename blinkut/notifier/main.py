import asyncio
import os

os.environ.setdefault("SERVICE_NAME", "notifier")

from prometheus_client import start_http_server  # noqa: E402

from ..common.db import db  # noqa: E402
from .service import order_notifier  # noqa: E402

METRICS_PORT = int(os.environ.get("METRICS_PORT", "3006"))


async def main() -> None:
    start_http_server(METRICS_PORT)  # the notifier has no API; this is only for Prometheus
    await db.connect()
    try:
        await order_notifier.run()
    finally:
        await db.close()


if __name__ == "__main__":
    asyncio.run(main())
