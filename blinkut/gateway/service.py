"""Gateway logic: authentication, rate limits, the flash-sale waiting room,
backpressure, forwarding, and the eval setup hook. Holds no state of its own."""

import uuid

import httpx
from fastapi import Request
from fastapi.responses import Response

from ..common.config import settings
from ..common.http import HttpError, service_client
from ..common.log import log
from ..common.metrics import metrics
from ..common.redisx import redis
from ..common.security import tokens
from ..common.singleton import Singleton
from .schemas import EvalSetupRequest, EvalSetupResponse, EvalUser

# Token bucket in Redis, on the Redis clock so every gateway instance agrees.
TOKEN_BUCKET = """
local now_parts = redis.call('TIME')
local now = tonumber(now_parts[1]) * 1000 + math.floor(tonumber(now_parts[2]) / 1000)
local rate = tonumber(ARGV[1]) / 1000
local burst = tonumber(ARGV[2])
local state = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(state[1]) or burst
local ts = tonumber(state[2]) or now
tokens = math.min(burst, tokens + (now - ts) * rate)
local allowed, wait_ms = 0, 0
if tokens >= 1 then
  tokens = tokens - 1
  allowed = 1
else
  wait_ms = math.ceil((1 - tokens) / rate)
end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', KEYS[1], math.ceil(burst / rate) + 1000)
return {allowed, wait_ms}
"""


class Authenticator(metaclass=Singleton):
    def user_id(self, request: Request) -> str:
        header = request.headers.get("authorization", "")
        token = header[7:] if header.lower().startswith("bearer ") else ""
        uid = tokens.verify(token) if token else None
        if uid is None:
            raise HttpError(401, "UNAUTHENTICATED", "Send Authorization: Bearer <token>")
        return uid


class RateLimiter(metaclass=Singleton):
    async def _take(self, key: str, rate: float, burst: float, reason: str) -> None:
        try:
            allowed, wait_ms = await redis.client.eval(TOKEN_BUCKET, 1, key, rate, burst)
        except Exception as err:
            log.warning("rate limiter unavailable, letting request through", error=str(err))
            return  # fail open: Postgres still guarantees zero oversell
        if not allowed:
            metrics.shed.labels(reason).inc()
            retry_after = max(1, -(-int(wait_ms) // 1000))
            raise HttpError(429, "TOO_MANY_REQUESTS", f"Slow down ({reason})",
                            headers={"Retry-After": str(retry_after)})

    async def per_user(self, user_id: str) -> None:
        await self._take(f"rl:user:{user_id}", settings.user_rate_per_s, settings.user_burst, "user_rate_limit")

    async def waiting_room(self, store_id: str, product_id: str) -> None:
        """Admits buyers of one item at a steady rate and sends the rest back with
        Retry-After, so the inventory row sees a flow it can handle."""
        await self._take(f"rl:item:{store_id}:{product_id}", settings.flash_admit_per_s,
                         settings.flash_admit_burst, "waiting_room")


class UpstreamProxy(metaclass=Singleton):
    """Forwards to the owning service. Backpressure: caps concurrent upstream calls
    in this instance and sheds the rest with 429."""

    PASS_HEADERS = ("retry-after", "x-cache")

    def __init__(self) -> None:
        self._inflight = 0

    def _relay(self, r: httpx.Response) -> Response:
        headers = {k: v for k, v in r.headers.items() if k.lower() in self.PASS_HEADERS}
        return Response(r.content, status_code=r.status_code, headers=headers,
                        media_type=r.headers.get("content-type", "application/json"))

    async def forward(self, base: str, path: str, *, method: str | None = None, json=None, headers=None,
                      params=None, timeout: float = 3.0) -> Response:
        if self._inflight >= settings.max_inflight:
            metrics.shed.labels("backpressure").inc()
            raise HttpError(429, "OVERLOADED", headers={"Retry-After": "1"})
        self._inflight += 1
        try:
            r = await service_client.call(base, path, method=method, json=json, headers=headers,
                                          params=params, timeout=timeout)
        except Exception as err:
            log.warning("upstream unavailable", upstream=base, error=str(err))
            raise HttpError(503, "UPSTREAM_UNAVAILABLE", headers={"Retry-After": "1"})
        finally:
            self._inflight -= 1
        return self._relay(r)

    async def forward_raw(self, base: str, path: str, raw: bytes, headers: dict) -> Response:
        """Byte-for-byte, for signed webhooks."""
        try:
            r = await service_client.http.post(base + path, content=raw, headers=service_client.headers(headers),
                                               timeout=5)
        except Exception:
            raise HttpError(503, "UPSTREAM_UNAVAILABLE", headers={"Retry-After": "1"})
        return self._relay(r)


class EvalSetupService(metaclass=Singleton):
    async def setup(self, req: EvalSetupRequest) -> EvalSetupResponse:
        """Test hook. Off unless EVAL_ENABLED is set on the deployment."""
        if not settings.eval_enabled:
            raise HttpError(404, "NOT_FOUND")
        product = await service_client.call(settings.catalog_url, "/internal/products", method="PUT",
                                            json={"store_id": req.store_id, "product_id": req.product_id})
        seeded = await service_client.call(settings.inventory_url, "/internal/eval/seed", timeout=10,
                                           json={"store_id": req.store_id, "product_id": req.product_id,
                                                 "stock": req.stock})
        if product.status_code != 200 or seeded.status_code != 200:
            raise HttpError(503, "SETUP_FAILED")
        users = []
        for _ in range(req.users):
            uid = f"usr_{uuid.uuid4().hex[:16]}"
            users.append(EvalUser(id=uid, token=tokens.issue(uid)))
        log.info("eval setup", store_id=req.store_id, product_id=req.product_id, stock=req.stock, users=req.users)
        return EvalSetupResponse(users=users, store_id=req.store_id, product_id=req.product_id, stock=req.stock)


authenticator = Authenticator()
rate_limiter = RateLimiter()
upstream = UpstreamProxy()
eval_setup_service = EvalSetupService()
