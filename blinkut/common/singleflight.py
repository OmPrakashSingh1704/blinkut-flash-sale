import asyncio
from collections.abc import Awaitable, Callable
from typing import TypeVar

T = TypeVar("T")


class SingleFlight:
    """Coalesces concurrent calls for the same key into one: the first caller runs
    the loader, everyone who arrives while it runs awaits the same result."""

    def __init__(self) -> None:
        self._calls: dict[str, asyncio.Future] = {}

    async def do(self, key: str, loader: Callable[[], Awaitable[T]]) -> T:
        running = self._calls.get(key)
        if running is not None:
            return await asyncio.shield(running)
        future = asyncio.get_running_loop().create_future()
        self._calls[key] = future
        try:
            result = await loader()
            future.set_result(result)
            return result
        except asyncio.CancelledError:
            future.cancel()
            raise
        except Exception as err:
            future.set_exception(err)
            future.exception()  # mark retrieved when nobody else was waiting
            raise
        finally:
            del self._calls[key]
