"""Public API. Routes only: every decision lives in gateway/service.py.

Versioning: the routes are served at /api/v1/... and at /api/..., which stays
an alias of v1 because the contract fixes those paths. Every response carries
API-Version. A client may send API-Version to ask for a version; asking for one
we don't serve gets 400. A future v2 gets its own router at /api/v2.
"""

import os

os.environ.setdefault("SERVICE_NAME", "gateway")

from urllib.parse import quote  # noqa: E402

from fastapi import APIRouter, Depends, Query, Request  # noqa: E402

from ..common.config import settings  # noqa: E402
from ..common.http import HttpError, create_app  # noqa: E402
from .schemas import EvalSetupRequest, EvalSetupResponse, ReserveRequest  # noqa: E402
from .service import authenticator, eval_setup_service, rate_limiter, upstream  # noqa: E402


def requested_version(request: Request) -> None:
    asked = request.headers.get("api-version")
    if asked is not None and asked not in settings.supported_api_versions:
        raise HttpError(400, "UNSUPPORTED_API_VERSION",
                        f"API-Version {asked} is not served; supported: {', '.join(settings.supported_api_versions)}")


v1 = APIRouter(dependencies=[Depends(requested_version)])


@v1.get("/stores/{store_id}/products")
async def list_products(store_id: str, limit: int = Query(default=50, ge=1, le=settings.catalog_max_page),
                        cursor: str | None = Query(default=None, max_length=100)):
    return await upstream.forward(settings.catalog_url, f"/stores/{quote(store_id, safe='')}/products",
                                  params={"limit": limit, **({"cursor": cursor} if cursor else {})})


@v1.post("/cart/reserve")
async def reserve(request: Request, body: ReserveRequest):
    uid = authenticator.user_id(request)
    await rate_limiter.per_user(uid)
    await rate_limiter.waiting_room(body.store_id, body.product_id)
    return await upstream.forward(settings.inventory_url, "/internal/reserve",
                                  json={**body.model_dump(), "user_id": uid})


@v1.post("/checkout")
async def checkout(request: Request):
    uid = authenticator.user_id(request)
    await rate_limiter.per_user(uid)
    headers = {"x-user-id": uid}
    for name in ("idempotency-key", "x-mock-payment"):
        if request.headers.get(name):
            headers[name] = request.headers[name]
    try:
        body = await request.json()
    except ValueError:
        raise HttpError(400, "INVALID_JSON")
    return await upstream.forward(settings.checkout_url, "/checkout", json=body, headers=headers, timeout=5.0)


@v1.get("/orders/{order_id}")
async def get_order(request: Request, order_id: str):
    uid = authenticator.user_id(request)
    return await upstream.forward(settings.checkout_url, f"/orders/{quote(order_id, safe='')}",
                                  headers={"x-user-id": uid})


@v1.post("/payments/webhook")
async def payment_webhook(request: Request):
    """Forwarded byte for byte: the signature covers the raw body."""
    headers = {"content-type": request.headers.get("content-type", "application/json")}
    for name in ("x-signature", "x-correlation-id"):
        if request.headers.get(name):
            headers[name] = request.headers[name]
    return await upstream.forward_raw(settings.checkout_url, "/payments/webhook", await request.body(), headers)


@v1.post("/eval/setup", response_model=EvalSetupResponse)
async def eval_setup(body: EvalSetupRequest):
    return await eval_setup_service.setup(body)


app = create_app("Blinkut Flash Sale API", internal_auth=False, use_db=False)
app.include_router(v1, prefix="/api/v1", tags=["v1"])
app.include_router(v1, prefix="/api", tags=["v1 (unversioned alias, kept for the contract)"])
