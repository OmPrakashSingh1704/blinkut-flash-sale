"""Ops copilot as an MCP server: tools an AI client (or a person) calls to ask
why something happened, backed by Prometheus, Loki and the orders table.

    python -m blinkut.ops.server            # stdio, for a local MCP client
    python -m blinkut.ops.server --http     # streamable HTTP on :3005/mcp, needs OPS_TOKEN

Over HTTP every request must carry `Authorization: Bearer <OPS_TOKEN>`.
"""

import argparse
import functools
import hmac
import os
from datetime import timedelta

os.environ.setdefault("SERVICE_NAME", "ops")

from mcp.server.mcpserver import MCPServer  # noqa: E402
from mcp.server.mcpserver.exceptions import ToolError  # noqa: E402
from mcp.server.transport_security import TransportSecuritySettings  # noqa: E402

from ..common.config import settings  # noqa: E402
from ..common.db import db  # noqa: E402
from .analysis import SERVICES, incident_analyzer  # noqa: E402
from .schemas import HealthReport, IncidentReport, LogLine, LogSearchResult, OrderTimeline  # noqa: E402
from .sources import SourceUnavailable, loki, prometheus, time_parser  # noqa: E402

INSTRUCTIONS = f"""Ops copilot for the Blinkut flash-sale system.
Services: {", ".join(SERVICES)}. Times without a date or offset are read in {settings.ops_timezone}.
To answer "why did X errors spike at HH:MM?", call explain_errors first; it returns a summary,
ranked causes with evidence and the queries behind them, grouped error logs and sample
correlation IDs. Then follow up with trace_request, search_logs or query_metrics to confirm.
Quote the evidence; do not guess beyond it."""

mcp = MCPServer("blinkut-ops", instructions=INSTRUCTIONS, version="1.0.0")


def clear_errors(tool):
    """Expected failures (a data source down, a bad query or time) reach the
    client as a readable message instead of a generic tool error."""
    @functools.wraps(tool)
    async def run(*args, **kwargs):
        try:
            return await tool(*args, **kwargs)
        except (SourceUnavailable, ValueError) as err:
            raise ToolError(str(err)) from err
    return run


def _line(item: dict, tz: str | None = None) -> LogLine:
    from datetime import datetime, timezone
    moment = datetime.fromtimestamp(item["ts"] / 1e9, timezone.utc)
    return LogLine(time=time_parser.local(moment, tz), service=item["service"], level=item["level"], line=item["line"])


@mcp.tool()
@clear_errors
async def explain_errors(service: str, at: str, window_minutes: int = 10, timezone: str | None = None) -> IncidentReport:
    """Explain an error spike: e.g. service="checkout", at="20:03".

    Finds the 5xx spike for the service (and the gateway routes in front of it)
    near the time, tests likely causes (a service down, failed or slow calls to a
    dependency, restarts, a traffic surge, payment failures), groups the warning
    and error logs, and returns ranked causes with evidence and queries.
    `at` accepts "20:03", "8:03 pm", "2026-12-26 20:03", ISO 8601, "-15m" or "now"."""
    return await incident_analyzer.explain(service, at, window_minutes, timezone)


@mcp.tool()
@clear_errors
async def service_health(at: str = "now", timezone: str | None = None) -> HealthReport:
    """Per-service request rate, 5xx ratio, p95 latency and up/down at a moment,
    plus load shedding and failing calls between services."""
    return await incident_analyzer.health(at, timezone)


@mcp.tool()
@clear_errors
async def firing_alerts() -> dict:
    """Alerts firing right now (rules in ops/alerts.yml), most severe first, each with its
    summary and suggested action. Start here when asked "is anything wrong?"."""
    rules = await prometheus.rules()
    order = {"critical": 0, "warning": 1, "info": 2}
    firing = [{"alert": a["labels"].get("alertname"), "severity": a["labels"].get("severity", ""),
               "since": a.get("activeAt"), "labels": {k: v for k, v in a["labels"].items()
                                                       if k not in ("alertname", "severity")},
               "summary": a.get("annotations", {}).get("summary"), "action": a.get("annotations", {}).get("action")}
              for group in rules for rule in group.get("rules", []) for a in rule.get("alerts", [])
              if a.get("state") == "firing"]
    firing.sort(key=lambda a: order.get(a["severity"], 9))
    return {"firing": firing, "rules": sum(len(g.get("rules", [])) for g in rules)}


@mcp.tool()
@clear_errors
async def query_metrics(promql: str, start: str | None = None, end: str = "now", step_seconds: int = 30,
                        timezone: str | None = None) -> dict:
    """Run a PromQL query. Without `start` it is an instant query at `end`; with
    `start` a range query. Useful metrics: http_request_duration_seconds
    (service, route, status), upstream_request_duration_seconds (service, target,
    outcome), inventory_reservations_total, checkout_orders_total (status, reason),
    gateway_shed_total, catalog_page_cache_total, outbox_published_total,
    events_consumed_total, inventory_stock_rows_out_of_range, live_items_selling_out_soon,
    gateway_sold_out_fallback_total, redis_memory_bytes, stream_consumer_lag, up, ALERTS."""
    end_t = time_parser.parse(end, timezone)
    if start is None:
        return {"type": "instant", "at": time_parser.local(end_t, timezone),
                "result": (await prometheus.instant(promql, end_t))[:50]}
    start_t = time_parser.parse(start, timezone)
    result = await prometheus.range(promql, start_t, end_t, max(step_seconds, 5))
    for series in result:
        series["values"] = series["values"][-120:]
    return {"type": "range", "from": time_parser.local(start_t, timezone), "to": time_parser.local(end_t, timezone),
            "result": result[:20]}


@mcp.tool()
@clear_errors
async def search_logs(service: str | None = None, level: str | None = None, contains: str | None = None,
                      start: str = "-15m", end: str = "now", limit: int = 100,
                      timezone: str | None = None) -> LogSearchResult:
    """Search the logs of every service. `service` and `level` are label filters
    (regex allowed, e.g. "checkout|inventory", "error|warning"); `contains` is a
    plain substring such as an order ID, a correlation ID or an error message."""
    query = loki.selector(service, level) + (f" |= {loki.quote(contains)}" if contains else "")
    items = await loki.lines(query, time_parser.parse(start, timezone), time_parser.parse(end, timezone),
                             limit=min(max(limit, 1), 1000))
    return LogSearchResult(query=query, count=len(items), lines=[_line(i, timezone) for i in items])


@mcp.tool()
@clear_errors
async def trace_request(correlation_id: str, start: str = "-24h", end: str = "now",
                        timezone: str | None = None) -> LogSearchResult:
    """Every log line, from every service, for one request (its correlation ID),
    oldest first: the path a request took and where it failed."""
    query = '{service=~".+"} |= ' + loki.quote(correlation_id)
    items = await loki.lines(query, time_parser.parse(start, timezone), time_parser.parse(end, timezone),
                             limit=500, direction="forward")
    return LogSearchResult(query=query, count=len(items), lines=[_line(i, timezone) for i in items])


@mcp.tool()
@clear_errors
async def order_timeline(order_id: str, timezone: str | None = None) -> OrderTimeline:
    """An order's current state from the database (status, failure reason, refund,
    times) and every log line that mentions it."""
    if db._pool is None:  # connect on first use; the copilot rarely needs the database
        await db.connect()
    row = await db.pool.fetchrow(
        "SELECT o.id, o.status, o.failure_reason, o.refund_status, o.store_id, o.product_id, o.qty, "
        "o.amount_paise, o.payment_id, o.reservation_id, o.created_at, o.updated_at, o.pay_deadline, "
        "r.status AS reservation_status, r.expires_at AS reservation_expires_at "
        "FROM checkout.orders o LEFT JOIN inventory.reservations r ON r.id = o.reservation_id WHERE o.id = $1",
        order_id)
    order = {k: (time_parser.local(v, timezone) if hasattr(v, "astimezone") else v) for k, v in row.items()} if row else None
    since = (row["created_at"] - timedelta(minutes=5)) if row else time_parser.parse("-24h", timezone)
    items = await loki.lines('{service=~".+"} |= ' + loki.quote(order_id), since,
                             time_parser.parse("now", timezone), limit=500, direction="forward")
    return OrderTimeline(order_id=order_id, order=order, logs=[_line(i, timezone) for i in items])


class BearerAuth:
    """Plain ASGI guard for the HTTP transport: Authorization: Bearer <OPS_TOKEN>."""

    def __init__(self, app, token: str) -> None:
        self.app, self.token = app, f"Bearer {token}".encode()

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            if scope["path"] == "/healthz":
                await send({"type": "http.response.start", "status": 200, "headers": [(b"content-type", b"application/json")]})
                await send({"type": "http.response.body", "body": b'{"ok":true}'})
                return
            given = dict(scope["headers"]).get(b"authorization", b"")
            if not hmac.compare_digest(given, self.token):
                await send({"type": "http.response.start", "status": 401, "headers": [
                    (b"content-type", b"application/json"), (b"www-authenticate", b"Bearer")]})
                await send({"type": "http.response.body", "body": b'{"error":"UNAUTHORIZED"}'})
                return
        await self.app(scope, receive, send)


def http_app():
    if len(settings.ops_token) < 16:
        raise SystemExit("set OPS_TOKEN (16+ characters) to serve the copilot over HTTP")
    app = mcp.streamable_http_app(
        json_response=True, stateless_http=True, host="0.0.0.0",
        # Behind Caddy and CloudFront the Host header is the public name; the token is the guard.
        transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False))
    return BearerAuth(app, settings.ops_token)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--http", action="store_true", help="serve streamable HTTP instead of stdio")
    parser.add_argument("--port", type=int, default=3005)
    args = parser.parse_args()
    if args.http:
        import uvicorn
        uvicorn.run(http_app(), host="0.0.0.0", port=args.port, log_level="warning")
    else:
        mcp.run("stdio")


if __name__ == "__main__":
    main()
