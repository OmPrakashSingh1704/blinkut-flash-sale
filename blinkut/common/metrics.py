from prometheus_client import Counter, Gauge, Histogram

from .singleton import Singleton


class Metrics(metaclass=Singleton):
    """Prometheus metrics. One instance, because Prometheus refuses duplicate names."""

    def __init__(self) -> None:
        # RED: rate and errors from the count by status, duration from the histogram.
        self.http_duration = Histogram(
            "http_request_duration_seconds", "HTTP request duration",
            ["service", "method", "route", "status"],
            buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5),
        )
        self.reservations = Counter("inventory_reservations_total", "Reservation attempts by result", ["result"])
        self.orders = Counter("checkout_orders_total", "Order state transitions", ["status", "reason"])
        # Every call to another service, by caller, target and outcome: what an
        # incident review needs to tell "checkout failed" from "inventory was down".
        self.upstream = Histogram(
            "upstream_request_duration_seconds", "Calls to other services",
            ["service", "target", "outcome"],
            buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5),
        )
        self.page_cache = Counter("catalog_page_cache_total", "Catalog page reads by layer and result",
                                  ["layer", "result"])
        self.shed = Counter("gateway_shed_total", "Requests rejected with 429 by reason", ["reason"])
        self.sold_out_answers = Counter("gateway_sold_out_answers_total",
                                        "Reserves answered 409 by the gateway from the sold-out flag")
        self.outbox_published = Counter("outbox_published_total", "Events relayed to the broker", ["schema"])
        self.consumed = Counter("events_consumed_total", "Events handled by consumers", ["stream", "group", "result"])
        # Sold out at the buyer's store: what the gateway did about it.
        self.sold_out_fallback = Counter(
            "gateway_sold_out_fallback_total",
            "Sold-out reserves by outcome: saved (reserved at a nearby store), offered (alternatives "
            "returned), none (no nearby store has it), missed (tried nearby stores, all gone)", ["outcome"])

        # Gauges set by one process at a time (a lease, or a periodic check): with several
        # processes, the most recent value is the true one.
        def gauge(name: str, doc: str, labels=()) -> Gauge:
            return Gauge(name, doc, list(labels), multiprocess_mode="mostrecent")

        self.live_selling_out_soon = gauge("live_items_selling_out_soon",
                                           "Items forecast to sell out within 5 minutes at the current rate")
        self.live_rebalance = gauge("live_transfers_suggested", "Stock transfers suggested between nearby stores")
        self.live_units_per_s = gauge("live_units_per_second", "Units reserved per second, over the last minute")
        self.stock_out_of_range = gauge("inventory_stock_rows_out_of_range",
                                        "Stock rows with available below 0 or above total (an oversell): "
                                        "checked in Postgres every 15 s")
        self.redis_memory = gauge("redis_memory_bytes", "Redis memory: used and the configured maximum", ["kind"])
        self.stream_lag = gauge("stream_consumer_lag", "Entries not yet delivered to a consumer group",
                                ["stream", "group"])
        self.stream_pending = gauge("stream_consumer_pending", "Entries delivered but not acknowledged",
                                    ["stream", "group"])


metrics = Metrics()
