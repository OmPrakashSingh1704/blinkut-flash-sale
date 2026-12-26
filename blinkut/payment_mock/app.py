import os

os.environ.setdefault("SERVICE_NAME", "payment-mock")

from fastapi import Header  # noqa: E402

from ..common.http import create_app  # noqa: E402
from .schemas import ChargeRequest, ChargeResponse, RefundRequest, RefundResponse  # noqa: E402
from .service import payment_provider as provider  # noqa: E402

app = create_app("Mock payment provider", use_db=False)


@app.post("/charges", status_code=202, response_model=ChargeResponse)
async def create_charge(body: ChargeRequest,
                        mock_outcome: str | None = Header(default=None, alias="x-mock-outcome")):
    return await provider.charge(body, mock_outcome)


@app.post("/refunds", response_model=RefundResponse)
async def refund(body: RefundRequest):
    return await provider.refund(body)
