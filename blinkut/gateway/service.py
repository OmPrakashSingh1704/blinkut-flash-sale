"""Gateway logic: authentication, rate limits, the flash-sale waiting room,
backpressure, forwarding, and the eval setup hook. Holds no state of its own."""

import random

from fastapi.responses import Response

from ..common.config import settings
from ..common.http import HttpError, UpstreamResponse, service_client, spread_retry_after
from ..common.log import log
from ..common.metrics import metrics
from ..common.redisx import redis
from ..common.security import tokens
from ..common.ids import new_id
from ..common.singleton import Singleton
from ..common.sold_out import sold_out_flag
from .schemas import EvalSetupRequest, EvalSetupResponse, EvalUser

# Token buckets in Redis, on the Redis clock so every gateway instance agrees.
# take() returns 0 if a token was taken, else the milliseconds until one is free.
_TAKE = """
local function take(key, rate_per_s, burst)
  local t = redis.call('TIME')
  local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
  local rate = tonumber(rate_per_s) / 1000
  burst = tonumber(burst)
  local state = redis.call('HMGET', key, 'tokens', 'ts')
  local tokens = tonumber(state[1]) or burst
  local ts = tonumber(state[2]) or now
  tokens = math.min(burst, tokens + (now - ts) * rate)
  local wait_ms = 0
  if tokens >= 1 then
    tokens = tokens - 1
  else
    wait_ms = math.ceil((1 - tokens) / rate)
  end
  redis.call('HSET', key, 'tokens', tokens, 'ts', now)
  redis.call('PEXPIRE', key, math.ceil(burst / rate) + 1000)
  return wait_ms
end
"""

# One bucket: {0 | wait_ms}.
TOKEN_BUCKET = _TAKE + """
return take(KEYS[1], ARGV[1], ARGV[2])
"""

# Everything a reserve asks Redis, in one call: the sold-out flag (KEYS[1]), then the
# buyer's bucket (KEYS[2]), then the item's waiting room (KEYS[3]). Returns {code, wait_ms}:
# 0 go ahead, 1 sold out, 2 buyer over their rate, 3 waiting room full. Same order and
# effect as three separate calls (a buyer refused by the waiting room has used a token).
RESERVE_GATE = _TAKE + """
if redis.call('EXISTS', KEYS[1]) == 1 then return {1, 0} end
local wait = take(KEYS[2], ARGV[1], ARGV[2])
if wait > 0 then return {2, wait} end
wait = take(KEYS[3], ARGV[3], ARGV[4])
if wait > 0 then return {3, wait} end
return {0, 0}
"""


class Authenticator(metaclass=Singleton):
    def user_id(self, token: str | None) -> str:
        uid = tokens.verify(token) if token else None
        if uid is None:
            raise HttpError(401, "UNAUTHENTICATED", "Send Authorization: Bearer <token>")
        return uid


class RateLimiter(metaclass=Singleton):
    """Per-buyer rate limits and the per-item waiting room, in Redis. The scripts are sent
    to Redis once and then called by their hash (EVALSHA), not resent with every request."""

    def __init__(self) -> None:
        self._scripts: dict = {}

    def _script(self, source: str):
        client = redis.client  # a script object belongs to the client it was made with
        found = self._scripts.get(source)
        if found is None or found[0] is not client:
            found = self._scripts[source] = (client, client.register_script(source))
        return found[1]

    @staticmethod
    def _refuse(reason: str, wait_ms: int) -> HttpError:
        metrics.shed.labels(reason).inc()
        # The bucket's wait plus jitter, so a crowd refused together doesn't return together.
        retry_after = max(1, -(-int(wait_ms) // 1000)) + random.randint(0, 2)
        return HttpError(429, "TOO_MANY_REQUESTS", f"Slow down ({reason})", headers={"Retry-After": str(retry_after)})

    async def per_user(self, user_id: str) -> None:
        try:
            wait_ms = await self._script(TOKEN_BUCKET)(keys=[f"rl:user:{user_id}"],
                                                       args=[settings.user_rate_per_s, settings.user_burst])
        except Exception as err:
            log.warning("rate limiter unavailable, letting request through", error=str(err))
            return  # fail open: Postgres still guarantees zero oversell
        if wait_ms:
            raise self._refuse("user_rate_limit", wait_ms)

    async def reserve_gate(self, user_id: str, store_id: str, product_id: str) -> None:
        """Before a reserve, in one Redis call: answer 409 if the item just sold out, then the
        buyer's rate limit, then the item's waiting room (admits buyers of one item at a
        steady rate and sends the rest back with Retry-After, so the inventory row sees a flow
        it can handle)."""
        try:
            code, wait_ms = await self._script(RESERVE_GATE)(
                keys=[sold_out_flag.key(store_id, product_id), f"rl:user:{user_id}", f"rl:item:{store_id}:{product_id}"],
                args=[settings.user_rate_per_s, settings.user_burst, settings.flash_admit_per_s, settings.flash_admit_burst])
        except Exception as err:
            log.warning("rate limiter unavailable, letting request through", error=str(err))
            return  # fail open: inventory and Postgres still decide
        if code == 1:
            metrics.sold_out_answers.inc()
            raise HttpError(409, "SOLD_OUT")
        if code == 2:
            raise self._refuse("user_rate_limit", wait_ms)
        if code == 3:
            raise self._refuse("waiting_room", wait_ms)


class UpstreamProxy(metaclass=Singleton):
    """Forwards to the owning service. Backpressure: caps concurrent upstream calls
    in this instance and sheds the rest with 429."""

    PASS_HEADERS = ("retry-after", "x-catalog-cache")

    def __init__(self) -> None:
        self._inflight = 0

    def _relay(self, r: UpstreamResponse) -> Response:
        headers = {k: v for k, v in r.headers.items() if k.lower() in self.PASS_HEADERS}
        return Response(r.content, status_code=r.status_code, headers=headers,
                        media_type=r.headers.get("content-type", "application/json"))

    async def forward(self, base: str, path: str, *, method: str | None = None, json=None, headers=None,
                      params=None, timeout: float = 3.0) -> Response:
        if self._inflight >= settings.max_inflight:
            metrics.shed.labels("backpressure").inc()
            raise HttpError(429, "OVERLOADED", headers={"Retry-After": spread_retry_after().decode()})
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
            r = await service_client.post_raw(base + path, raw, headers)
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
            uid = new_id("usr_")  # the whole id: its start is the timestamp
            users.append(EvalUser(id=uid, token=tokens.issue(uid)))
        log.info("eval setup", store_id=req.store_id, product_id=req.product_id, stock=req.stock, users=req.users)
        return EvalSetupResponse(users=users, store_id=req.store_id, product_id=req.product_id, stock=req.stock)


authenticator = Authenticator()
rate_limiter = RateLimiter()
upstream = UpstreamProxy()
eval_setup_service = EvalSetupService()
