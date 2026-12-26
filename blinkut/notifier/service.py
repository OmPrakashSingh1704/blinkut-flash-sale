"""Notification worker: tells the customer when an order is confirmed or cancelled."""

import asyncpg

from ..common.consumer import StreamConsumer
from ..common.events import CHECKOUT_STREAM
from ..common.log import log
from ..common.singleton import Singleton
from .schemas import Notification, OrderEventData

TEMPLATES = {
    "order.confirmed": "Your order {order_id} is confirmed.",
    "order.cancelled": "Your order {order_id} was cancelled ({reason}). Any payment will be refunded.",
}


class NotificationService(metaclass=Singleton):
    def compose(self, event: dict) -> Notification | None:
        template = TEMPLATES.get(event["type"])
        if template is None:
            return None
        data = OrderEventData(**event["data"])
        return Notification(event_id=event["event_id"], order_id=data.order_id, user_id=data.user_id,
                            kind=event["type"],
                            text=template.format(order_id=data.order_id, reason=data.failure_reason or "unknown"))

    async def save(self, conn: asyncpg.Connection, note: Notification) -> None:
        await conn.execute(
            "INSERT INTO notify.notifications (event_id, order_id, user_id, kind) VALUES ($1, $2, $3, $4)",
            note.event_id, note.order_id, note.user_id, note.kind)

    async def send(self, note: Notification) -> None:
        # A real deployment would call an SMS or push provider here.
        log.step("notification sent", user_id=note.user_id, order_id=note.order_id, text=note.text)


notification_service = NotificationService()


class OrderNotifier(StreamConsumer):
    stream = CHECKOUT_STREAM
    group = "notifier"
    schema = "notify"

    async def apply(self, conn: asyncpg.Connection, event: dict) -> bool:
        note = notification_service.compose(event)
        if note is None:
            return False
        await notification_service.save(conn, note)
        return True

    async def after_commit(self, event: dict, changed: bool) -> None:
        if changed:
            await notification_service.send(notification_service.compose(event))


order_notifier = OrderNotifier()
