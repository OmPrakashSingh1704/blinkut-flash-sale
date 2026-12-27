"""Public API. Routes only: every decision lives in gateway/service.py.

Versioning: the routes are served at /api/v1/... and at /api/..., which stays
an alias of v1 because the contract fixes those paths. Every response carries
API-Version. A client may send API-Version to ask for a version; asking for one
we don't serve gets 400. A future v2 gets its own router at /api/v2.
"""

import os
import re
from pathlib import Path

os.environ.setdefault("SERVICE_NAME", "gateway")

from urllib.parse import quote  # noqa: E402

from fastapi import APIRouter, Depends, Header, Query, Request, Security  # noqa: E402
from fastapi.responses import Response  # noqa: E402
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer  # noqa: E402

from ..common.config import settings  # noqa: E402
from ..common.http import HttpError, create_app  # noqa: E402
from ..common.live import SNAPSHOT as LIVE_SNAPSHOT  # noqa: E402
from ..common.metrics import metrics  # noqa: E402
from ..common.page_cache import page_cache_reader  # noqa: E402
from ..common.redisx import redis  # noqa: E402
from .schemas import (CheckoutRequest, ErrorResponse, EvalSetupRequest, EvalSetupResponse, Order,  # noqa: E402
                      PaymentWebhookPayload, ProductPage, ReserveRequest, ReserveResponse, SoldOutResponse,
                      WebhookAck)
from .service import (authenticator, eval_setup_service, rate_limiter, sold_out_fallback,  # noqa: E402
                      upstream)

DESCRIPTION = """Zero-oversell flash sale API.

* Authenticate with `Authorization: Bearer <token>` (tokens come from `POST /api/eval/setup` in test deployments).
* Errors always have the shape `{"error": "<CODE>", "message": "..."}`.
* `429` and `503` carry `Retry-After` (seconds).
* Every route is served at `/api/v1/...` and at `/api/...` (an alias of v1). Responses carry `API-Version`.
"""

bearer = HTTPBearer(auto_error=False, scheme_name="BearerAuth", description="JWT from POST /api/eval/setup")

RETRY_AFTER = {"Retry-After": {"description": "Seconds to wait before retrying", "schema": {"type": "integer"}}}


def err(description: str, *, retry: bool = False) -> dict:
    out: dict = {"model": ErrorResponse, "description": description}
    if retry:
        out["headers"] = RETRY_AFTER
    return out


COMMON = {
    400: err("Invalid input (BAD_REQUEST) or unsupported API-Version (UNSUPPORTED_API_VERSION)"),
    429: err("Rate limited (TOO_MANY_REQUESTS) or overloaded (OVERLOADED)", retry=True),
    503: err("A downstream service is unavailable", retry=True),
}
AUTHED = {**COMMON, 401: err("Missing or invalid bearer token (UNAUTHENTICATED)")}


def requested_version(api_version: str | None = Header(
        default=None, alias="API-Version",
        description="Optional. Ask for a specific API version; only 1 is served.")) -> None:
    if api_version is not None and api_version not in settings.supported_api_versions:
        raise HttpError(400, "UNSUPPORTED_API_VERSION",
                        f"API-Version {api_version} is not served; supported: {', '.join(settings.supported_api_versions)}")


def current_user(credentials: HTTPAuthorizationCredentials | None = Security(bearer)) -> str:
    return authenticator.user_id(credentials.credentials if credentials else None)


v1 = APIRouter(dependencies=[Depends(requested_version)])


@v1.get("/stores/{store_id}/products", response_model=ProductPage, responses=COMMON,
        summary="List a store's products (paginated, cached)")
async def list_products(store_id: str, limit: int = Query(default=50, ge=1, le=settings.catalog_max_page),
                        cursor: str | None = Query(default=None, max_length=100,
                                                   description="next_cursor from the previous page")):
    # Fresh page already cached: answer from Redis without calling the catalog. On a
    # miss the catalog builds the page, with its stampede protection, as before.
    try:
        _, _, body = await page_cache_reader.read_fresh(store_id, limit, cursor)
    except Exception:
        body = None  # Redis trouble: the catalog copes on its own
    if body:
        metrics.page_cache.labels("gateway", "HIT").inc()
        return Response(body, media_type="application/json",
                        headers={"x-catalog-cache": "HIT", "cache-control": PAGE_CACHE_CONTROL})
    metrics.page_cache.labels("gateway", "MISS").inc()
    r = await upstream.forward(settings.catalog_url, f"/stores/{quote(store_id, safe='')}/products",
                               params={"limit": limit, **({"cursor": cursor} if cursor else {})})
    r.headers["cache-control"] = PAGE_CACHE_CONTROL if r.status_code == 200 else "no-store"
    return r


@v1.post("/cart/reserve", status_code=201, response_model=ReserveResponse, summary="Hold units of a product",
         responses={**AUTHED,
                    404: err("Unknown product at this store (PRODUCT_NOT_FOUND)"),
                    409: {"model": SoldOutResponse,
                          "description": "Not enough stock left (SOLD_OUT), with the nearest stores that still have it"},
                    429: err("Rate limited, waiting room full (TOO_MANY_REQUESTS) or overloaded", retry=True)})
async def reserve(body: ReserveRequest, uid: str = Depends(current_user)):
    # One Redis call: just sold out (answered here: after a sell-out most reserves are
    # repeats, and each would otherwise cost a call to inventory), the buyer's rate limit,
    # and the item's waiting room.
    try:
        await rate_limiter.reserve_gate(uid, body.store_id, body.product_id)
        relayed = await upstream.forward(settings.inventory_url, "/internal/reserve",
                                         json={**body.model_dump(exclude={"nearest_if_sold_out"}), "user_id": uid})
    except HttpError as e:
        if e.code != "SOLD_OUT":
            raise
        relayed = None
    if relayed is not None and not (relayed.status_code == 409 and b"SOLD_OUT" in relayed.body):
        return relayed
    # Sold out here: offer (or, if asked, reserve at) the nearest stores that have it.
    return await sold_out_fallback.handle(body, uid)


@v1.post("/checkout", status_code=201, response_model=Order, summary="Turn a reservation into an order and pay",
         responses={**AUTHED,
                    200: {"model": Order, "description": "Repeat of an earlier checkout: the same order"},
                    404: err("Unknown reservation, or not yours (RESERVATION_NOT_FOUND)"),
                    409: err("The hold expired (RESERVATION_EXPIRED)"),
                    422: err("Idempotency-Key reused for a different reservation (IDEMPOTENCY_KEY_REUSED)")})
async def checkout(body: CheckoutRequest, uid: str = Depends(current_user),
                   idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=200,
                                                 description="Required. Retries with the same key return the same order."),
                   mock_payment: str | None = Header(default=None, alias="X-Mock-Payment",
                                                     description="Testing only: succeed, fail or drop")):
    await rate_limiter.per_user(uid)
    headers = {"x-user-id": uid, "idempotency-key": idempotency_key}
    if mock_payment:
        headers["x-mock-payment"] = mock_payment
    return await upstream.forward(settings.checkout_url, "/checkout", json=body.model_dump(), headers=headers,
                                  timeout=5.0)


@v1.get("/orders/{order_id}", response_model=Order, summary="Order status (CONFIRMED once paid)",
        responses={**AUTHED, 404: err("Unknown order, or not yours (ORDER_NOT_FOUND)")})
async def get_order(order_id: str, uid: str = Depends(current_user)):
    return await upstream.forward(settings.checkout_url, f"/orders/{quote(order_id, safe='')}",
                                  headers={"x-user-id": uid})


@v1.post("/payments/webhook", response_model=WebhookAck, summary="Payment provider callback",
         responses={**COMMON, 401: err("Missing, invalid or expired signature (INVALID_SIGNATURE)")},
         openapi_extra={"requestBody": {"required": True, "content": {
             "application/json": {"schema": PaymentWebhookPayload.model_json_schema()}}}})
async def payment_webhook(request: Request, x_signature: str = Header(
        alias="X-Signature",
        description='t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>; rejected if older than 5 minutes')):
    """Forwarded byte for byte: the signature covers the raw body."""
    headers = {"content-type": request.headers.get("content-type", "application/json"), "x-signature": x_signature}
    return await upstream.forward_raw(settings.checkout_url, "/payments/webhook", await request.body(), headers)


@v1.get("/live", summary="The live sale, for the war room: stock per store, sell-out forecast, suggested transfers",
        responses={**COMMON, 404: err("No sale has started yet (NO_SALE)")})
async def live_sale():
    """One Redis read: the snapshot the catalog rebuilds every 3 seconds. Public and
    read-only, like the product pages."""
    body = await redis.client.get(LIVE_SNAPSHOT)
    if not body:
        raise HttpError(404, "NO_SALE")
    return Response(body, media_type="application/json", headers={"cache-control": "public, max-age=2"})


@v1.post("/eval/setup", response_model=EvalSetupResponse, summary="Test hook: seed stock and create users",
         responses={**COMMON, 404: err("Disabled on this deployment (EVAL_ENABLED not set)")})
async def eval_setup(body: EvalSetupRequest):
    return await eval_setup_service.setup(body)


# Priority under overload: checkout and payment webhooks are never shed. Only buyers
# already holding stock can check out (at most the stock size), and dropping them
# lets holds expire unsold. Catalog reads and new reserves are shed first.
# Public pages, fresh for a second. A CDN may keep serving the previous page while
# it fetches the next (stale-while-revalidate) or while the origin is failing or
# too slow (stale-if-error), so a busy origin never makes readers wait or fail.
PAGE_CACHE_CONTROL = "public, max-age=1, stale-while-revalidate=10, stale-if-error=60"

NEVER_SHED = frozenset(f"{prefix}/{path}" for prefix in ("/api/v1", "/api")
                       for path in ("checkout", "payments/webhook", "live")) | {"/warroom"}  # war room: one Redis read
app = create_app("Blinkut Flash Sale API", internal_auth=False, use_db=False, description=DESCRIPTION,
                 shed_on_queue_time=True, never_shed=NEVER_SHED)
app.include_router(v1, prefix="/api/v1", tags=["v1"])

def _warroom_page() -> bytes:
    """The page, with the basemap key (if set) put in. Only a plain key is accepted, so
    nothing from the environment can turn into markup or script."""
    page = (Path(__file__).parent / "warroom.html").read_text(encoding="utf-8")
    key = settings.carto_api_key if re.fullmatch(r"[A-Za-z0-9_-]{8,128}", settings.carto_api_key) else ""
    return page.replace("__CARTO_API_KEY__", key).encode()


WARROOM = _warroom_page()


@app.get("/warroom", include_in_schema=False)
async def warroom():
    """The war room: a live map of the sale. A static page that polls /api/v1/live."""
    return Response(WARROOM, media_type="text/html; charset=utf-8", headers={"cache-control": "public, max-age=60"})

app.include_router(v1, prefix="/api", tags=["v1 (unversioned alias, kept for the contract)"])
