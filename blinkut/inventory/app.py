import os

os.environ.setdefault("SERVICE_NAME", "inventory")

from ..common.http import create_app  # noqa: E402
from ..common.outbox import outbox  # noqa: E402
from .schemas import (HoldRequest, ReleaseRequest, Reservation, ReserveRequest, ReserveResponse,  # noqa: E402
                      SeedRequest, StockLevel)
from .service import inventory_service as service  # noqa: E402


async def relay() -> None:
    await outbox.run_relay("inventory")


app = create_app("Blinkut inventory service", background=[relay, service.run_sweeper, service.run_invariant_check])


@app.post("/internal/reserve", status_code=201, response_model=ReserveResponse)
async def reserve(body: ReserveRequest):
    return await service.reserve(body)


@app.get("/internal/reservations/{reservation_id}", response_model=Reservation)
async def get_reservation(reservation_id: str):
    return await service.get(reservation_id)


@app.post("/internal/reservations/{reservation_id}/checkout", response_model=Reservation)
async def hold_for_checkout(reservation_id: str, body: HoldRequest):
    return await service.hold_for_checkout(reservation_id, body.user_id, body.hold_seconds)


@app.post("/internal/reservations/{reservation_id}/confirm", response_model=Reservation)
async def confirm(reservation_id: str):
    return await service.confirm(reservation_id)


@app.post("/internal/reservations/{reservation_id}/release", response_model=Reservation)
async def release(reservation_id: str, body: ReleaseRequest | None = None):
    return await service.release(reservation_id, (body or ReleaseRequest()).reason)


@app.post("/internal/eval/seed", response_model=StockLevel)
async def seed(body: SeedRequest):
    return await service.seed(body.store_id, body.product_id, body.stock)
