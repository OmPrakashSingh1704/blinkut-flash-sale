"""Checkout's calls to other services, one client object per service."""


from ..common.config import settings
from ..common.http import UpstreamResponse, service_client
from ..common.singleton import Singleton
from .schemas import ChargeResult


class InventoryClient(metaclass=Singleton):
    async def hold_for_checkout(self, reservation_id: str, user_id: str, hold_seconds: float) -> UpstreamResponse:
        return await service_client.call(settings.inventory_url, f"/internal/reservations/{reservation_id}/checkout",
                                          json={"user_id": user_id, "hold_seconds": hold_seconds})

    async def confirm(self, reservation_id: str) -> UpstreamResponse:
        return await service_client.call(settings.inventory_url, f"/internal/reservations/{reservation_id}/confirm",
                                          json={})

    async def release(self, reservation_id: str, reason: str) -> UpstreamResponse:
        return await service_client.call(settings.inventory_url, f"/internal/reservations/{reservation_id}/release",
                                          json={"reason": reason})


class CatalogClient(metaclass=Singleton):
    async def price_paise(self, store_id: str, product_id: str) -> int | None:
        r = await service_client.call(settings.catalog_url, f"/internal/products/{store_id}/{product_id}", timeout=1.0)
        return r.json()["price_paise"] if r.status_code == 200 else None


class PaymentClient(metaclass=Singleton):
    async def charge(self, order_id: str, amount_paise: int, mock_outcome: str | None = None) -> ChargeResult:
        """The order id is the provider's idempotency key, so a retry never charges twice."""
        r = await service_client.call(
            settings.payment_url, "/charges",
            headers={"x-mock-outcome": mock_outcome} if mock_outcome else None,
            json={"order_id": order_id, "amount_paise": amount_paise,
                  "webhook_url": settings.checkout_url + "/payments/webhook"},
        )
        r.raise_for_status()
        return ChargeResult(**r.json())

    async def refund(self, order_id: str, payment_id: str | None) -> None:
        r = await service_client.call(settings.payment_url, "/refunds",
                                      json={"order_id": order_id, "payment_id": payment_id})
        r.raise_for_status()


inventory_client = InventoryClient()
catalog_client = CatalogClient()
payment_client = PaymentClient()
