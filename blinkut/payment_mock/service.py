"""A mock payment provider that behaves like a real one under stress: webhooks
arrive late, are signed, sometimes report failure, sometimes arrive twice, and
sometimes never arrive at all."""

import asyncio
import random

from ..common.config import settings
from ..common.http import service_client
from ..common.ids import new_id
from ..common.jitter import jitter_up
from ..common.log import correlation_id, log
from ..common.redisx import redis
from ..common.security import webhook_signer
from ..common.singleton import Singleton
from .schemas import ChargeRequest, ChargeResponse, PaymentWebhook, RefundRequest, RefundResponse

OUTCOMES = ("succeed", "fail", "drop")


class PaymentProvider(metaclass=Singleton):
    def __init__(self) -> None:
        self._charges: dict[str, str] = {}  # used only if Redis is down
        self._tasks: set[asyncio.Task] = set()

    @staticmethod
    def pick_outcome(forced: str | None) -> str:
        if forced in OUTCOMES:
            return forced
        roll = random.random()
        if roll < settings.pay_drop_rate:
            return "drop"
        return "fail" if roll < settings.pay_drop_rate + settings.pay_fail_rate else "succeed"

    async def _payment_id_for(self, order_id: str) -> tuple[str, bool]:
        """Idempotent by order id. Returns the payment id and whether it is new."""
        candidate = new_id("pay_")
        try:
            if await redis.client.set(f"charge:{order_id}", candidate, nx=True, ex=jitter_up(86_400)):
                return candidate, True
            return await redis.client.get(f"charge:{order_id}"), False
        except Exception:
            created = order_id not in self._charges
            return self._charges.setdefault(order_id, candidate), created

    async def charge(self, req: ChargeRequest, forced_outcome: str | None) -> ChargeResponse:
        payment_id, created = await self._payment_id_for(req.order_id)
        if created:
            outcome = self.pick_outcome(forced_outcome)
            task = asyncio.create_task(self._settle(req, payment_id, outcome, correlation_id.get()))
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)
            log.info("charge accepted", order_id=req.order_id, payment_id=payment_id, outcome=outcome)
        return ChargeResponse(payment_id=payment_id)

    async def refund(self, req: RefundRequest) -> RefundResponse:
        refund_id = f"rfd_{req.order_id}"
        log.info("refund issued", order_id=req.order_id, payment_id=req.payment_id, refund_id=refund_id)
        return RefundResponse(refund_id=refund_id)

    async def _settle(self, req: ChargeRequest, payment_id: str, outcome: str, cid: str | None) -> None:
        await asyncio.sleep(random.uniform(settings.pay_min_delay_s, settings.pay_max_delay_s))
        if outcome == "drop":
            log.info("webhook dropped on purpose", order_id=req.order_id)
            return
        event = PaymentWebhook(id=new_id("evt_"),
                               type="payment.succeeded" if outcome == "succeed" else "payment.failed",
                               order_id=req.order_id, payment_id=payment_id, amount_paise=req.amount_paise)
        await self._deliver(req.webhook_url, event, cid)
        if random.random() < settings.pay_duplicate_rate:
            await asyncio.sleep(random.uniform(0.1, 1.0))
            await self._deliver(req.webhook_url, event, cid)

    async def _deliver(self, url: str, event: PaymentWebhook, cid: str | None) -> None:
        """Signed delivery with retries and backoff, like a real provider."""
        raw = event.model_dump_json().encode()
        for attempt in range(6):
            try:
                headers = {"content-type": "application/json", "x-signature": webhook_signer.sign(raw)}
                if cid:
                    headers["x-correlation-id"] = cid
                r = await service_client.post_raw(url, raw, headers, internal=False)
                if r.status_code < 300:
                    return
                log.warning("webhook rejected", status=r.status_code, attempt=attempt, order_id=event.order_id)
            except Exception as err:
                log.warning("webhook delivery failed", error=str(err), attempt=attempt, order_id=event.order_id)
            await asyncio.sleep(min(2 ** attempt, 30))


payment_provider = PaymentProvider()
