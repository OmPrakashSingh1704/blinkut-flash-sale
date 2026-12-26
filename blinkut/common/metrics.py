from prometheus_client import Counter, Histogram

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


metrics = Metrics()
