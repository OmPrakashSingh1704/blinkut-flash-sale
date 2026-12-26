"""Randomized TTLs for everything cached in Redis.

Keys written together (a page warmed by a burst, every item that sold out in the same
second, prices loaded when a sale opens) would otherwise expire together, and all their
readers would miss and reload at once: a stampede on the database or another service.
Spreading each TTL by a random factor spreads those expiries out.

jitter()    for caches: anywhere in +/- spread. A little shorter or longer is fine.
jitter_up() for markers that guard against doing something twice (a charge request, a
            charge's idempotency record): only longer, never earlier than the guarantee.

Deadlines that mean something are never jittered: a reservation hold (the buyer's
expires_at), a token's lifetime, a lock's lease.
"""
import random

SPREAD = 0.2  # +/- 20%


def jitter(ttl: float, spread: float = SPREAD) -> int:
    """ttl, in any unit, randomly between (1 - spread) and (1 + spread) times; at least 1."""
    return max(1, round(ttl * random.uniform(1 - spread, 1 + spread)))


def jitter_up(ttl: float, spread: float = SPREAD) -> int:
    """ttl, in any unit, randomly between 1 and (1 + spread) times: never shorter."""
    return max(1, round(ttl * random.uniform(1, 1 + spread)))
