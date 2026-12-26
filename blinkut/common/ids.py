"""Time-ordered ids (UUID version 7, RFC 9562) for everything the services create.

The first 48 bits are the Unix time in milliseconds and the rest is random, so ids
created later sort later. New rows then go to the end of their primary-key and other
B-tree indexes instead of a random page, which keeps inserts cheap under load, and an
id tells when it was made (see created_at).

uuid.uuid7 is in the standard library from Python 3.14; on 3.13 the uuid6 package
provides it. Both make ids from one process strictly increasing, even within a
millisecond. The backport does it by moving the timestamp 1 ms ahead for each id made
within the same millisecond, so after a burst (the eval setup creating 5,000 users at
once) ids lead the clock by up to that many ms, and created_at reads them as later.
Ids made at under 1,000 a second per process, as the services make them, keep the clock.

The leading characters are the timestamp: never shorten one of these ids to make it
unique (use the whole value).
"""
import uuid
from datetime import datetime, timezone

try:
    from uuid import uuid7
except ImportError:  # Python < 3.14
    from uuid6 import uuid7

__all__ = ["uuid7", "new_id", "created_at"]


def new_id(prefix: str = "") -> str:
    """A prefixed id such as "ord_0195f3…" (32 hex characters after the prefix)."""
    return f"{prefix}{uuid7().hex}"


def created_at(value: "str | uuid.UUID") -> datetime:
    """When a uuid7, or an id from new_id, was made (millisecond precision)."""
    if isinstance(value, str):
        value = uuid.UUID(value.rpartition("_")[2])
    return datetime.fromtimestamp((value.int >> 80) / 1000, tz=timezone.utc)
