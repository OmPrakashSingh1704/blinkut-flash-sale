from datetime import datetime, timezone

from .config import settings
from .ids import uuid7
from .log import correlation_id

INVENTORY_STREAM = "inventory.events"
CHECKOUT_STREAM = "checkout.events"
SCHEMA_VERSION = 1  # bump only for a breaking change; see docs/events.md


class UnsupportedEventVersion(Exception):
    pass


def check_version(event: dict) -> None:
    """Consumers refuse versions they don't understand rather than misread them."""
    version = event.get("schema_version", 1)
    if version not in settings.event_schema_versions:
        raise UnsupportedEventVersion(f"unsupported schema_version {version}")


def make_event(type_: str, key: str, data: dict) -> dict:
    """The envelope every event uses. docs/events.md lists the data for each type."""
    return {
        "event_id": str(uuid7()),
        "type": type_,
        "schema_version": SCHEMA_VERSION,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "key": key,  # ordering key: "<store_id>:<product_id>" or the order id
        "correlation_id": correlation_id.get(),
        "data": data,
    }
