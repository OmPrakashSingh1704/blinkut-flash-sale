"""Builds ops/grafana/dashboards/blinkut.json, the dashboard Grafana loads at start.

    python ops/grafana/build_dashboard.py
"""

import json
import os
from pathlib import Path

PROM = {"type": "prometheus", "uid": "prom"}
LOKI = {"type": "loki", "uid": "loki"}
CLOUDWATCH = {"type": "cloudwatch", "uid": "cloudwatch"}
EXPR = {"type": "__expr__", "uid": "__expr__"}  # Grafana server-side expressions
MIXED = {"type": "datasource", "uid": "-- Mixed --"}  # each query names its own source
# The CloudFront distribution in front of the app (editable on the dashboard).
DISTRIBUTION = os.environ.get("CDN_DISTRIBUTION_ID", "E10MT3U0LFLSKJ")

_panels: list[dict] = []
_y = 0


def row(title: str) -> None:
    global _y
    _panels.append({"type": "row", "title": title, "collapsed": False,
                    "gridPos": {"x": 0, "y": _y, "w": 24, "h": 1}, "id": len(_panels) + 1})
    _y += 1


def panel(kind: str, title: str, targets: list[dict], *, w: int = 8, h: int = 8, x: int = 0,
          unit: str | None = None, description: str = "", newline: bool = False, options: dict | None = None,
          ds: dict = PROM, names: dict[str, str] | None = None) -> None:
    """names: display name per query refId, for lines computed by an expression."""
    global _y
    p = {
        "type": kind, "title": title, "description": description, "datasource": ds,
        "gridPos": {"x": x, "y": _y, "w": w, "h": h}, "id": len(_panels) + 1,
        "targets": [{"datasource": ds, **t, "refId": chr(65 + i)} for i, t in enumerate(targets)],
        "fieldConfig": {"defaults": {"unit": unit} if unit else {}, "overrides": [
            {"matcher": {"id": "byFrameRefID", "options": ref}, "properties": [{"id": "displayName", "value": name}]}
            for ref, name in (names or {}).items()]},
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
    return {"datasource": PROM, "expr": expr, "legendFormat": legend}


def cloudfront(metric: str, stat: str, label: str = "", hide: bool = False) -> dict:
    """A CloudFront metric for the dashboard's distribution, per minute."""
    return {"datasource": CLOUDWATCH, "queryMode": "Metrics", "metricQueryType": 0, "metricEditorMode": 0,
            "region": "us-east-1", "namespace": "AWS/CloudFront", "metricName": metric,
            "dimensions": {"DistributionId": "$distribution", "Region": "Global"}, "matchExact": True,
            "statistic": stat, "period": "60", "id": "", "expression": "", "label": label, "hide": hide}


def per_second(ref: str) -> dict:
    """A per-minute CloudWatch sum as a rate."""
    return {"datasource": EXPR, "type": "math", "expression": f"${ref} / 60"}


SERVER_RPS = 'sum(rate(http_request_duration_seconds_count{service="gateway",route!~"/metrics|/healthz"}[1m]))'


def build() -> dict:
    global _y
    row("Alerts")
    _panels.append({
        "type": "table", "title": "Firing alerts", "datasource": PROM, "id": len(_panels) + 1,
        "gridPos": {"x": 0, "y": _y, "w": 24, "h": 5},
        "description": "Rules in ops/alerts.yml. Empty when all is well. Also in Prometheus at /alerts.",
        "targets": [{"datasource": PROM, "refId": "A", "expr": 'ALERTS{alertstate="firing"}', "format": "table",
                     "instant": True}],
        "transformations": [{"id": "organize", "options": {
            "excludeByName": {"Time": True, "Value": True, "__name__": True, "alertstate": True, "job": True},
            "indexByName": {"severity": 0, "alertname": 1}}}],
        "fieldConfig": {"defaults": {}, "overrides": []}, "options": {"showHeader": True},
    })
    _y += 5

    row("Overview")
    stat = {"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "value", "graphMode": "area"}
    cdn_note = ("All requests, including product pages CloudFront answers from its cache, which never reach "
                "the server. From CloudWatch: per minute, a few minutes behind.")
    # A graph, not a stat: hover anywhere on it to read requests/s at that moment.
    panel("timeseries", "Requests/s (hover for any moment)",
          [cloudfront("Requests", "Sum", hide=True), per_second("A"), prom(SERVER_RPS, "reached the server")],
          w=6, h=5, x=0, unit="reqps", ds=MIXED, names={"B": "all (CDN)"},
          options={"legend": {"displayMode": "list", "placement": "bottom", "calcs": ["lastNotNull", "max"]},
                   "tooltip": {"mode": "multi", "sort": "desc"}},
          description=cdn_note + " The server line is every request that reached the gateway.")
    panel("stat", "Errors: CDN 5xx", [cloudfront("5xxErrorRate", "Average")],
          w=3, h=5, x=6, unit="percent", options=stat, ds=CLOUDWATCH, description=cdn_note)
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
    panel("timeseries", "Requests/s",
          [cloudfront("Requests", "Sum", hide=True), per_second("A"), prom(SERVER_RPS, "reached the server")],
          w=12, unit="reqps", ds=MIXED, names={"B": "all (CDN)"}, description=cdn_note)
    panel("timeseries", "CDN error rate", [cloudfront("4xxErrorRate", "Average", "4xx"),
                                           cloudfront("5xxErrorRate", "Average", "5xx")],
          w=6, x=12, unit="percent", ds=CLOUDWATCH, description=cdn_note)
    panel("timeseries", "CDN bandwidth", [cloudfront("BytesDownloaded", "Sum", hide=True), per_second("A")],
          w=6, x=18, unit="Bps", ds=MIXED, names={"B": "to clients"}, description=cdn_note)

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

    row("Live sale (from the war room's Redis view; /warroom)")
    panel("timeseries", "Units reserved per second", [prom("max(live_units_per_second)", "units/s")], unit="short")
    panel("timeseries", "Sell-out forecast and transfers", [
        prom("max(live_items_selling_out_soon)", "items selling out within 5 min"),
        prom("max(live_transfers_suggested)", "transfers suggested")], x=8, unit="short")
    panel("timeseries", "Sold out at the buyer's store: what happened", [prom(
        "sum by (outcome) (rate(gateway_sold_out_fallback_total[1m]))", "{{outcome}}")], x=16, unit="reqps",
        description="saved: reserved at a nearby store instead; offered: nearby stores listed in the 409; "
                    "none: no nearby store had it; missed: tried nearby stores, all gone.")
    panel("stat", "Stock rows out of range (oversold)", [prom("max(inventory_stock_rows_out_of_range)")], w=6,
          description="Checked by inventory in Postgres every 15 s. Must be 0.",
          options={"colorMode": "background", "graphMode": "none"})
    panel("timeseries", "Redis memory used", [prom(
        'max(redis_memory_bytes{kind="used"}) / max(redis_memory_bytes{kind="max"} > 0)', "used / max")],
        w=9, x=6, unit="percentunit")
    panel("timeseries", "Event consumer lag", [prom("max by (stream, group) (stream_consumer_lag)", "{{group}} ← {{stream}}"),
                                              prom("max by (stream, group) (stream_consumer_pending)", "{{group}} pending")],
          w=9, x=15, unit="short")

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
        "panels": _panels, "templating": {"list": [
            {"name": "distribution", "label": "CloudFront distribution", "type": "textbox",
             "query": DISTRIBUTION, "current": {"text": DISTRIBUTION, "value": DISTRIBUTION}, "hide": 0}]}, "annotations": {"list": []},
    }


if __name__ == "__main__":
    out = Path(__file__).parent / "dashboards" / "blinkut.json"
    out.write_text(json.dumps(build(), indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"wrote {out} ({len(_panels)} panels)")
