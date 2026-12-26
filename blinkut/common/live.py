"""Live sale state, kept in Redis only.

The catalog's event consumer writes it as inventory events arrive (it already sees
every stock change). The gateway reads it to offer the nearest stores when an item
sells out, and the war room reads one snapshot of it. None of this touches Postgres:
Postgres stays the source of truth, and this is a fast, disposable mirror of it.

Keys:
  live:geo                  GEO set of stores (positions)
  live:avail:{product}      hash  store_id -> units available
  live:items:{sale}         hash  "store|product" -> "available,total"
  live:sales                zset  sale -> last change (unix seconds)
  live:sold:{bucket}        hash  "store|product" -> units reserved in that 10-second window
  live:snapshot             the war room's JSON, rebuilt every few seconds
  live:invariant            inventory's own stock check (JSON)
"""

import hashlib
import math

GEO = "live:geo"
SALES = "live:sales"
SNAPSHOT = "live:snapshot"
INVARIANT = "live:invariant"
BUCKET_S = 10
KEEP_S = 7 * 86_400  # mirrors of a sale outlive it by a week, then go


def avail(product_id: str) -> str:
    return f"live:avail:{product_id}"


def items(sale: str) -> str:
    return f"live:items:{sale}"


def sold(bucket: int) -> str:
    return f"live:sold:{bucket}"


def sale_of(store_id: str) -> str:
    """Stores of one sale share a prefix: store_1 ... store_500 -> "store";
    w0401_store_001 -> "w0401_store"."""
    return store_id.rsplit("_", 1)[0] if "_" in store_id else store_id


# Where dark stores would be: India's largest cities, weighted roughly by size.
CITIES = (
    ("Mumbai", 19.076, 72.878, 14), ("Delhi", 28.614, 77.209, 14), ("Bengaluru", 12.972, 77.595, 12),
    ("Hyderabad", 17.385, 78.487, 9), ("Chennai", 13.083, 80.271, 8), ("Kolkata", 22.573, 88.364, 8),
    ("Pune", 18.520, 73.857, 7), ("Ahmedabad", 23.023, 72.571, 6), ("Jaipur", 26.912, 75.787, 4),
    ("Lucknow", 26.847, 80.947, 4), ("Gurugram", 28.459, 77.027, 4), ("Noida", 28.535, 77.391, 3),
    ("Chandigarh", 30.733, 76.779, 2), ("Kochi", 9.931, 76.267, 2), ("Indore", 22.720, 75.858, 2),
    ("Bhubaneswar", 20.296, 85.825, 1),
)
_WEIGHTS = sum(c[3] for c in CITIES)
CITY_RADIUS_KM = 12


def place(store_id: str) -> tuple[str, float, float]:
    """A store's city and position. Stores here carry no address, so each is placed
    deterministically from its id: the same store always lands in the same spot, on
    every server. A real deployment would read the store's address instead."""
    h = hashlib.sha1(store_id.encode()).digest()
    pick = int.from_bytes(h[:4], "big") % _WEIGHTS
    for name, lat, lng, weight in CITIES:
        if pick < weight:
            break
        pick -= weight
    # Uniform over a disc around the city centre.
    r = CITY_RADIUS_KM * math.sqrt(int.from_bytes(h[4:8], "big") / 2**32)
    theta = 2 * math.pi * int.from_bytes(h[8:12], "big") / 2**32
    lat_off = r * math.cos(theta) / 111.0
    lng_off = r * math.sin(theta) / (111.0 * math.cos(math.radians(lat)))
    return name, round(lat + lat_off, 5), round(lng + lng_off, 5)


def distance_km(a: tuple[float, float], b: tuple[float, float]) -> float:
    lat1, lng1, lat2, lng2 = map(math.radians, (*a, *b))
    h = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lng2 - lng1) / 2) ** 2
    return 2 * 6371.0 * math.asin(math.sqrt(h))
