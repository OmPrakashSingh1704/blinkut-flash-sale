import os

os.environ.setdefault("SERVICE_NAME", "checkout")

from fastapi import Header, Request  # noqa: E402
from fastapi.responses import Response  # noqa: E402

from ..common.http import create_app, current_user  # noqa: E402
from ..common.outbox import outbox  # noqa: E402
from .saga import checkout_saga  # noqa: E402
from .schemas import CheckoutRequest, OrderView, WebhookAck  # noqa: E402
from .service import checkout_service as service  # noqa: E402


async def relay() -> None:
    await outbox.run_relay("checkout")


app = create_app("Blinkut checkout service", background=[relay, checkout_saga.run_sweeper],
                 public_paths=frozenset({"/payments/webhook"}))  # authenticated by X-Signature instead


@app.post("/checkout", status_code=201, response_model=OrderView)
async def checkout(request: Request, body: CheckoutRequest,
                   idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
                   mock_outcome: str | None = Header(default=None, alias="X-Mock-Payment")):
    order, created = await service.checkout(current_user(request), body.reservation_id, idempotency_key, mock_outcome)
    return Response(OrderView.json(order), status_code=201 if created else 200, media_type="application/json")


@app.get("/orders/{order_id}", response_model=OrderView)
async def get_order(request: Request, order_id: str):
    return Response(OrderView.json(await service.get_order(current_user(request), order_id)),
                    media_type="application/json")


@app.post("/payments/webhook", response_model=WebhookAck)
async def payment_webhook(request: Request):
    return await service.handle_webhook(await request.body(), request.headers.get("x-signature"))
