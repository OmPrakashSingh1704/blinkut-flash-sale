import asyncio

from redis.asyncio import Redis

from .config import settings
from .singleton import Singleton


class RedisClient(metaclass=Singleton):
    """The one Redis connection pool for this process."""

    def __init__(self) -> None:
        self._client: Redis | None = None
        self._loop: asyncio.AbstractEventLoop | None = None

    @property
    def client(self) -> Redis:
        """For short commands on the request path. Times out fast so callers can degrade.
        A pool belongs to one event loop; a new loop (tests start one each) gets a new pool."""
        loop = asyncio.get_running_loop()
        if self._client is None or self._loop is not loop:
            self._loop = loop
            self._client = Redis.from_url(
                settings.redis_url, decode_responses=True, max_connections=200,
                socket_timeout=settings.redis_timeout_s, socket_connect_timeout=settings.redis_timeout_s,
            )
        return self._client

    @staticmethod
    def blocking_connection() -> Redis:
        """A dedicated connection for a consumer's blocking reads, which would
        otherwise hold a pooled connection for seconds at a time."""
        return Redis.from_url(settings.redis_url, decode_responses=True, socket_connect_timeout=2)

    async def close(self) -> None:
        if self._client is not None and self._loop is asyncio.get_running_loop():
            await self._client.aclose()
        self._client = None


redis = RedisClient()
