"""Builds ops/grafana/dashboards/blinkut.json, the dashboard Grafana loads at start.

    python ops/grafana/build_dashboard.py
"""

import json
from pathlib import Path

PROM = {"type": "prometheus", "uid": "prom"}
LOKI = {"type": "loki", "uid": "loki"}

_panels: list[dict] = []
_y = 0


def row(title: str) -> None:
    global _y
    _panels.append({"type": "row", "title": title, "collapsed": False,
                    "gridPos": {"x": 0, "y": _y, "w": 24, "h": 1}, "id": len(_panels) + 1})
    _y += 1


def panel(kind: str, title: str, targets: list[dict], *, w: int = 8, h: int = 8, x: int = 0,
          unit: str | None = None, description: str = "", newline: bool = False, options: dict | None = None,
          ds: dict = PROM) -> None:
    global _y
    p = {
        "type": kind, "title": title, "description": description, "datasource": ds,
        "gridPos": {"x": x, "y": _y, "w": w, "h": h}, "id": len(_panels) + 1,
        "targets": [{**t, "refId": chr(65 + i), "datasource": ds} for i, t in enumerate(targets)],
        "fieldConfig": {"defaults": {"unit": unit} if unit else {}, "overrides": []},
        "options": options or {},
    }
    if kind == "timeseries":
        p["fieldConfig"]["defaults"]["custom"] = {"lineWidth": 1, "fillOpacity": 8, "showPoints": "never"}
        p["options"] = {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"},
                        **(options or {})}
    _panels.append(p)
    if newline or x + w >= 24:
        _y += h


def prom(expr: str, legend: str = "") -> dict:
    return {"expr": expr, "legendFormat": legend}


def build() -> dict:
    row("Overview")
    stat = {"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "value", "graphMode": "area"}
    cdn_note = "All requests, including product pages CloudFront answers from its cache. From CloudWatch: per minute, about 2 minutes behind."
    # A graph, not a stat: hover anywhere on it to read requests/s at that moment.
    panel("timeseries", "Requests/s (hover for any moment)", [
        prom("cdn_requests_per_second", "all (CDN)"),
        prom('sum(rate(http_request_duration_seconds_count{service="gateway",route!~"/metrics|/healthz"}[1m]))',
             "reached the server")],
        w=6, h=5, x=0, unit="reqps",
        options={"legend": {"displayMode": "list", "placement": "bottom", "calcs": ["lastNotNull", "max"]},
                 "tooltip": {"mode": "multi", "sort": "desc"}},
        description=cdn_note + " The server line is every request that reached the gateway.")
    panel("stat", "Errors: CDN 5xx", [prom('cdn_error_ratio{class="5xx"}')],
          w=3, h=5, x=6, unit="percentunit", options=stat, description=cdn_note)
    panel("stat", "Errors: server 5xx", [prom(
        'sum(rate(http_request_duration_seconds_count{status=~"5.."}[1m])) / clamp_min(sum(rate(http_request_duration_seconds_count[1m])), 1e-9)')],
        w=3, h=5, x=9, unit="percentunit", options=stat)
    panel("stat", "p95 latency (server)", [prom(
        'histogram_quantile(0.95, sum by (le) (rate(http_request_duration_seconds_bucket{service="gateway",route!~"/metrics|/healthz"}[1m])))')],
        w=3, h=5, x=12, unit="s", options=stat)
    panel("stat", "Shed (429)/s", [prom("sum(rate(gateway_shed_total[1m]))")], w=3, h=5, x=15, unit="reqps", options=stat)
    panel("stat", "Orders confirmed (1h)", [prom('sum(increase(checkout_orders_total{status="CONFIRMED"}[1h]))')],
          w=3, h=5, x=18, options=stat)
    panel("stat", "Services up", [prom('sum(up{job="blinkut"})'), prom('count(up{job="blinkut"})')],
          w=3, h=5, x=21, options={**stat, "textMode": "value_and_name"})

    row("Traffic: everything vs what reached the server")
    panel("timeseries", "Requests/s", [
        prom("cdn_requests_per_second", "all (CDN)"),
        prom('sum(rate(http_request_duration_seconds_count{service="gateway",route!~"/metrics|/healthz"}[1m]))', "reached the server")],
        w=12, unit="reqps", description=cdn_note)
    panel("timeseries", "CDN error rate", [prom("cdn_error_ratio", "{{class}}")], w=6, x=12, unit="percentunit",
          description=cdn_note)
    panel("timeseries", "CDN bandwidth", [prom("cdn_bytes_per_second", "to clients")], w=6, x=18, unit="Bps",
          description=cdn_note)

    row("RED by service")
    panel("timeseries", "Rate", [prom(f'sum by (service) (rate(http_request_duration_seconds_count{{route!~"/metrics|/healthz"}}[1m]))', "{{service}}")],
          unit="reqps")
    panel("timeseries", "Errors: 5xx share", [prom(
        'sum by (service) (rate(http_request_duration_seconds_count{status=~"5.."}[1m])) / sum by (service) (rate(http_request_duration_seconds_count[1m]))',
        "{{service}}")], x=8, unit="percentunit")
    panel("timeseries", "Duration: p95", [prom(
        'histogram_quantile(0.95, sum by (service, le) (rate(http_request_duration_seconds_bucket{route!~"/metrics|/healthz"}[1m])))',
        "{{service}}")], x=16, unit="s")
    panel("timeseries", "Responses by route and status (4xx/5xx)", [prom(
        'sum by (service, route, status) (rate(http_request_duration_seconds_count{status=~"[45].."}[1m]))',
        "{{service}} {{route}} {{status}}")], w=24, newline=True, unit="reqps")

    row("Flash sale")
    panel("timeseries", "Reservations by result", [prom("sum by (result) (rate(inventory_reservations_total[1m]))", "{{result}}")],
          unit="reqps")
    panel("timeseries", "Order transitions", [prom("sum by (status) (rate(checkout_orders_total[1m]))", "{{status}}")],
          x=8, unit="reqps")
    panel("timeseries", "Cancellations by reason", [prom(
        'sum by (reason) (rate(checkout_orders_total{status="CANCELLED"}[5m]))', "{{reason}}")], x=16, unit="reqps")
    panel("timeseries", "Load shed by reason", [prom("sum by (reason) (rate(gateway_shed_total[1m]))", "{{reason}}"),
                                               prom("sum(rate(gateway_sold_out_answers_total[1m]))", "sold out (answered by gateway)")],
          unit="reqps")
    panel("timeseries", "Catalog page cache hit ratio", [prom(
        'sum by (layer) (rate(catalog_page_cache_total{result=~"HIT|STALE"}[1m])) / sum by (layer) (rate(catalog_page_cache_total[1m]))',
        "{{layer}}")], x=8, unit="percentunit")
    panel("timeseries", "Services up", [prom('up{job="blinkut"}', "{{service}}")], x=16,
          options={"legend": {"displayMode": "list", "placement": "bottom"}})

    row("Dependencies")
    panel("timeseries", "Failed calls between services", [prom(
        'sum by (service, target, outcome) (rate(upstream_request_duration_seconds_count{outcome!="ok"}[1m]))',
        "{{service}} → {{target}}: {{outcome}}")], w=12, unit="reqps",
        description="Calls from one service to another that did not succeed: unreachable, timeout, 5xx or 4xx.")
    panel("timeseries", "Call latency p95 by target", [prom(
        'histogram_quantile(0.95, sum by (target, le) (rate(upstream_request_duration_seconds_bucket[1m])))', "{{target}}")],
        w=12, x=12, unit="s")

    row("Events")
    panel("timeseries", "Outbox events published", [prom("sum by (schema) (rate(outbox_published_total[1m]))", "{{schema}}")],
          w=12, unit="reqps")
    panel("timeseries", "Events consumed by result", [prom(
        "sum by (group, result) (rate(events_consumed_total[1m]))", "{{group}}: {{result}}")], w=12, x=12, unit="reqps")

    row("Logs")
    panel("timeseries", "Warnings and errors by service", [{"expr": 'sum by (service, level) (count_over_time({level=~"error|warning"}[1m]))',
                                                              "legendFormat": "{{service}} {{level}}"}], w=24, h=7, newline=True, ds=LOKI)
    panel("logs", "Warnings and errors", [{"expr": '{level=~"error|warning"}'}], w=24, h=12, newline=True, ds=LOKI,
          options={"showTime": True, "wrapLogMessage": True, "sortOrder": "Descending", "enableLogDetails": True},
          description="Every line carries correlation_id: search it in Explore to follow one request across services.")

    return {
        "uid": "blinkut", "title": "Blinkut flash sale", "tags": ["blinkut"], "timezone": "browser",
        "schemaVersion": 39, "version": 1,
        "graphTooltip": 2,  # shared tooltip: hovering one graph shows that moment on all of them
        "refresh": "10s", "time": {"from": "now-30m", "to": "now"},
        "panels": _panels, "templating": {"list": []}, "annotations": {"list": []},
    }


if __name__ == "__main__":
    out = Path(__file__).parent / "dashboards" / "blinkut.json"
    out.write_text(json.dumps(build(), indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"wrote {out} ({len(_panels)} panels)")
