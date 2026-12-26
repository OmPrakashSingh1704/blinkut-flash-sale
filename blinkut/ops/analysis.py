"""Incident analysis: answers "why did <service> errors spike at <time>?" from
metrics and logs, with the evidence and the queries behind each claim.

It is deliberately plain code, not a model: an AI client (through MCP) or a
person reads the report and can rerun every query. The steps:

1. Find the spike: 5xx per minute for the service, and for the gateway routes
   that front it, around the given time, against the baseline before it.
2. Test causes and score them: a service stopped answering Prometheus; calls
   from the service to a dependency failed; a dependency got slow; a process
   restarted; traffic surged; payments failed (business errors, not 5xx).
3. Group the warning and error logs in the spike by service and message, and
   keep correlation IDs to follow single requests.
"""

from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from statistics import median

from ..common.singleton import Singleton
from .schemas import Cause, Evidence, HealthReport, IncidentReport, LogGroup, ServiceHealth, Spike
from .sources import loki, prometheus, time_parser

SERVICES = ("gateway", "catalog", "inventory", "checkout", "payment-mock", "notifier")
STEP_S = 15


def _f(value: float) -> str:
    return f"{value:.1f}".rstrip("0").rstrip(".")


class IncidentAnalyzer(metaclass=Singleton):

    # ---------- 1. the spike ----------

    async def _errors_per_min(self, service: str, start: datetime, end: datetime) -> tuple[list[tuple[datetime, float]], str]:
        """5xx per minute for the service: the larger of what it answered itself and
        what the gateway answered on the routes in front of it. Not the sum: a 503
        from checkout relayed by the gateway is one failed request, not two."""
        own = (f'(sum(rate(http_request_duration_seconds_count{{service="{service}",status=~"5.."}}[1m])) or vector(0)) * 60')
        query = own
        if service != "gateway":
            edge = (f'(sum(rate(http_request_duration_seconds_count{{service="gateway",status=~"5..",'
                    f'route=~".*{service.split("-")[0]}.*"}}[1m])) or vector(0)) * 60')
            query = f"max(label_replace({own}, \"s\", \"own\", \"\", \"\") or label_replace({edge}, \"s\", \"edge\", \"\", \"\"))"
        result = await prometheus.range(query, start, end, STEP_S)
        points = [(datetime.fromtimestamp(float(t), timezone.utc), float(v)) for t, v in (result[0]["values"] if result else [])]
        return points, query

    @staticmethod
    def _find_spike(points: list[tuple[datetime, float]], at: datetime) -> tuple[float, datetime | None, datetime | None, datetime | None, float]:
        before = [v for t, v in points if t < at - timedelta(minutes=2)]
        baseline = median(before) if before else 0.0
        threshold = max(baseline * 3, baseline + 1.0)
        hot = [(t, v) for t, v in points if v > threshold]
        if not hot:
            return baseline, None, None, None, 0.0
        # The run of elevated points nearest the asked time.
        nearest = min(hot, key=lambda tv: abs((tv[0] - at).total_seconds()))
        index = points.index(nearest)
        lo = index
        while lo > 0 and points[lo - 1][1] > threshold:
            lo -= 1
        hi = index
        while hi < len(points) - 1 and points[hi + 1][1] > threshold:
            hi += 1
        peak_t, peak_v = max(points[lo:hi + 1], key=lambda tv: tv[1])
        ended = points[hi + 1][0] if hi < len(points) - 1 else None
        return baseline, points[lo][0], ended, peak_t, peak_v

    async def _by_route_status(self, service: str, start: datetime, end: datetime) -> dict[str, int]:
        seconds = max(60, int((end - start).total_seconds()))
        query = (f'sum by (service, route, status) (increase(http_request_duration_seconds_count'
                 f'{{status=~"5..",service=~"{service}|gateway"}}[{seconds}s]))')
        out = {}
        for item in await prometheus.instant(query, end):
            count = round(float(item["value"][1]))
            m = item["metric"]
            if count and (m.get("service") == service or service.split("-")[0] in m.get("route", "")):
                out[f'{m.get("service")} {m.get("route")} {m.get("status")}'] = count
        return dict(sorted(out.items(), key=lambda kv: -kv[1]))

    # ---------- 2. causes ----------

    async def _down_targets(self, start: datetime, end: datetime) -> Cause | None:
        query = 'min by (service) (up{job="blinkut"})'
        evidence, worst = [], 0.0
        for series in await prometheus.range(query, start, end, STEP_S):
            downs = [datetime.fromtimestamp(float(t), timezone.utc) for t, v in series["values"] if float(v) == 0]
            if downs:
                name = series["metric"].get("service", "?")
                worst = max(worst, len(downs) * STEP_S)
                evidence.append(Evidence(source="metrics", query=query, detail=(
                    f"{name} stopped answering Prometheus from {time_parser.local(downs[0])} "
                    f"to about {time_parser.local(downs[-1] + timedelta(seconds=STEP_S))} ({len(downs) * STEP_S}s)")))
        if not evidence:
            return None
        names = ", ".join(e.detail.split(" stopped")[0] for e in evidence)
        return Cause(title=f"{names} was down or unreachable", confidence="high", score=80 + min(worst, 120) / 10,
                     evidence=evidence)

    async def _failed_calls(self, service: str, start: datetime, end: datetime) -> Cause | None:
        seconds = max(60, int((end - start).total_seconds()))
        query = (f'sum by (service, target, outcome) (increase(upstream_request_duration_seconds_count'
                 f'{{outcome!="ok",outcome!="4xx"}}[{seconds}s]))')
        rows = []
        for item in await prometheus.instant(query, end):
            count = float(item["value"][1])
            m = item["metric"]
            # Calls made by the service, and calls the gateway made to it.
            if count >= 1 and (m.get("service") == service or m.get("target") == service):
                rows.append((count, m.get("service"), m.get("target"), m.get("outcome")))
        if not rows:
            return None
        rows.sort(reverse=True)
        total = sum(r[0] for r in rows)
        by_target = Counter()
        for count, _caller, target, _outcome in rows:
            by_target[target] += count
        target, count = by_target.most_common(1)[0]
        evidence = [Evidence(source="metrics", query=query, detail=f"{c:.0f} failed calls {caller} → {tgt} ({outcome})")
                    for c, caller, tgt, outcome in rows[:6]]
        share = count / total
        title = (f"calls to {target} failed" if target != service
                 else f"{service} itself failed calls from the gateway")
        return Cause(title=title, confidence="high" if share > 0.6 and total >= 5 else "medium",
                     score=50 + 30 * share + min(total, 200) / 20, evidence=evidence)

    async def _slow_dependency(self, service: str, at: datetime, start: datetime, end: datetime) -> Cause | None:
        query = (f'histogram_quantile(0.95, sum by (target, le) (rate(upstream_request_duration_seconds_bucket'
                 f'{{service="{service}"}}[2m])))')
        before = {r["metric"].get("target"): float(r["value"][1]) for r in await prometheus.instant(query, start)}
        during = {r["metric"].get("target"): float(r["value"][1]) for r in await prometheus.instant(query, at)}
        evidence = []
        for target, p95 in during.items():
            base = before.get(target)
            if p95 == p95 and p95 > 0.5 and (base is None or base != base or p95 > 3 * base):
                evidence.append(Evidence(source="metrics", query=query, detail=(
                    f"p95 of {service} → {target} calls was {p95 * 1000:.0f} ms"
                    + (f" (before: {base * 1000:.0f} ms)" if base == base and base is not None else ""))))
        if not evidence:
            return None
        return Cause(title="a dependency became slow", confidence="medium", score=45, evidence=evidence)

    async def _restarts(self, start: datetime, end: datetime) -> Cause | None:
        query = 'process_start_time_seconds{job="blinkut"}'
        evidence = []
        for series in await prometheus.range(query, start, end, STEP_S):
            values = [float(v) for _, v in series["values"]]
            if len(set(values)) > 1:
                started = datetime.fromtimestamp(values[-1], timezone.utc)
                evidence.append(Evidence(source="metrics", query=query, detail=(
                    f"{series['metric'].get('service', '?')} restarted at {time_parser.local(started)}")))
        if not evidence:
            return None
        return Cause(title="a service restarted during the window", confidence="medium", score=40, evidence=evidence)

    async def _traffic(self, start: datetime, at: datetime) -> Cause | None:
        query = 'sum(rate(http_request_duration_seconds_count{service="gateway",route!~"/metrics|/healthz"}[1m]))'
        base = prometheus.scalar(await prometheus.instant(query, start))
        now = prometheus.scalar(await prometheus.instant(query, at))
        shed_q = "sum(increase(gateway_shed_total[5m]))"
        shed = prometheus.scalar(await prometheus.instant(shed_q, at + timedelta(minutes=2)))
        if now < max(5.0, base * 3) and shed < 10:
            return None
        evidence = [Evidence(source="metrics", query=query, detail=f"gateway traffic {_f(now)} req/s at the spike vs {_f(base)} req/s before")]
        if shed >= 10:
            evidence.append(Evidence(source="metrics", query=shed_q, detail=f"{shed:.0f} requests shed with 429 around the spike"))
        return Cause(title="a traffic surge (overload)", confidence="medium", score=35 + min(now / max(base, 1), 10), evidence=evidence)

    async def _payment_failures(self, start: datetime, end: datetime) -> Cause | None:
        seconds = max(60, int((end - start).total_seconds()))
        query = f'sum by (reason) (increase(checkout_orders_total{{status="CANCELLED"}}[{seconds}s]))'
        rows = [(float(r["value"][1]), r["metric"].get("reason") or "?") for r in await prometheus.instant(query, end)]
        rows = [r for r in rows if r[0] >= 3]
        if not rows:
            return None
        evidence = [Evidence(source="metrics", query=query, detail=f"{c:.0f} orders cancelled: {reason}") for c, reason in sorted(rows, reverse=True)]
        return Cause(title="orders failed for business reasons (payments), not server errors", confidence="low",
                     score=20 + min(sum(c for c, _ in rows), 50) / 5, evidence=evidence)

    # ---------- 3. logs ----------

    async def _log_groups(self, start: datetime, end: datetime) -> tuple[list[LogGroup], list[str], str]:
        query = '{level=~"error|warning"}'
        lines = await loki.lines(query, start, end, limit=2000)
        groups: dict[tuple, list[dict]] = defaultdict(list)
        cids = Counter()
        for item in lines:
            line = item["line"]
            message = line.get("msg") if isinstance(line, dict) else str(line)[:120]
            detail = ""
            if isinstance(line, dict):
                detail = line.get("upstream") or line.get("error") or line.get("path") or ""
                if line.get("correlation_id"):
                    cids[line["correlation_id"]] += 1
            groups[(item["service"], item["level"], message, str(detail)[:80])].append(line)
        out = [LogGroup(service=svc, level=lvl, message=f"{msg}" + (f" ({det})" if det else ""), count=len(items),
                        example=items[0] if isinstance(items[0], dict) else {"line": items[0]})
               for (svc, lvl, msg, det), items in groups.items()]
        out.sort(key=lambda g: -g.count)
        return out[:10], [c for c, _ in cids.most_common(3)], query

    # ---------- the report ----------

    async def explain(self, service: str, at_text: str, window_minutes: int = 10, tz: str | None = None,
                      question: str | None = None) -> IncidentReport:
        service = service.strip().lower()
        if service not in SERVICES:
            raise ValueError(f"unknown service {service!r}; one of {', '.join(SERVICES)}")
        at = time_parser.parse(at_text, tz)
        now = datetime.now(timezone.utc)
        start = at - timedelta(minutes=window_minutes)
        end = min(at + timedelta(minutes=window_minutes), now)

        points, err_query = await self._errors_per_min(service, start, end)
        baseline, s_start, s_end, peak_t, peak_v = self._find_spike(points, at)
        span_start = s_start or at - timedelta(minutes=2)
        span_end = (s_end or end) if s_start else at + timedelta(minutes=2)
        by_route = await self._by_route_status(service, span_start, span_end)
        own_total = sum(n for k, n in by_route.items() if k.startswith(f"{service} "))
        edge_total = sum(n for k, n in by_route.items() if k.startswith("gateway ") and service != "gateway")
        total = max(own_total, edge_total)  # a relayed error is one failed request

        probe_start = span_start - timedelta(minutes=1)
        probe_end = min(span_end + timedelta(minutes=1), now)
        candidates = [
            await self._down_targets(probe_start, probe_end),
            await self._failed_calls(service, span_start, span_end),
            await self._slow_dependency(service, peak_t or at, start, end),
            await self._restarts(probe_start, probe_end),
            await self._traffic(start, peak_t or at),
            await self._payment_failures(span_start, span_end),
        ]
        causes = sorted([c for c in candidates if c], key=lambda c: -c.score)
        logs, cids, log_query = await self._log_groups(span_start, span_end)

        spike = Spike(service=service, start=time_parser.local(s_start, tz), end=time_parser.local(s_end, tz),
                      peak_at=time_parser.local(peak_t, tz), peak_errors_per_min=round(peak_v, 1),
                      baseline_errors_per_min=round(baseline, 1), total_errors=total, by_route_status=by_route)

        if s_start is None:
            summary = (f"No {service} 5xx spike found around {time_parser.local(at, tz)}: "
                       f"errors stayed at about {_f(baseline)}/min.")
            if causes:
                summary += f" Closest signal: {causes[0].title}."
        else:
            when = f"from {spike.start}" + (f" to {spike.end}" if spike.end else " and still going")
            summary = (f"{service} errors spiked {when} (peak {_f(peak_v)}/min at {spike.peak_at}, "
                       f"baseline {_f(baseline)}/min; {total} 5xx responses).")
            if causes:
                top = causes[0]
                summary += f" Most likely cause: {top.title}: {top.evidence[0].detail}."
                if len(causes) > 1:
                    summary += " Also seen: " + "; ".join(c.title for c in causes[1:3]) + "."
            else:
                summary += " No dependency, restart or traffic signal explains it; read the top log messages."

        next_steps = []
        if cids:
            next_steps.append(f"trace_request('{cids[0]}') to follow one failing request across services")
        if causes and causes[0].evidence[0].query:
            next_steps.append(f"rerun: {causes[0].evidence[0].query}")
        next_steps.append(f"error series: {err_query}")
        next_steps.append(f"logs: {log_query}")

        return IncidentReport(
            question=question or f"why did {service} errors spike at {at_text}?",
            timezone=str(time_parser.zone(tz)),
            window=f"{time_parser.local(start, tz)} → {time_parser.local(end, tz)}",
            summary=summary, spike=spike, causes=causes, top_log_messages=logs,
            sample_correlation_ids=cids, next_steps=next_steps)

    async def health(self, at_text: str = "now", tz: str | None = None) -> HealthReport:
        at = time_parser.parse(at_text, tz)
        rate = await prometheus.instant('sum by (service) (rate(http_request_duration_seconds_count{route!~"/metrics|/healthz"}[1m]))', at)
        errs = await prometheus.instant('sum by (service) (rate(http_request_duration_seconds_count{status=~"5.."}[1m]))', at)
        p95 = await prometheus.instant('histogram_quantile(0.95, sum by (service, le) (rate(http_request_duration_seconds_bucket{route!~"/metrics|/healthz"}[1m])))', at)
        up = await prometheus.instant('min by (service) (up{job="blinkut"})', at)
        shed = prometheus.scalar(await prometheus.instant("sum(rate(gateway_shed_total[1m]))", at))
        failing = await prometheus.instant('sum by (service, target, outcome) (rate(upstream_request_duration_seconds_count{outcome!="ok"}[1m])) > 0', at)

        by = lambda res: {r["metric"].get("service"): float(r["value"][1]) for r in res}  # noqa: E731
        rate_m, err_m, p95_m, up_m = by(rate), by(errs), by(p95), by(up)
        services = []
        for name in SERVICES:
            r = rate_m.get(name, 0.0)
            p = p95_m.get(name)
            services.append(ServiceHealth(service=name, up=up_m.get(name, 0.0) == 1.0, requests_per_s=round(r, 2),
                                          error_ratio=round(err_m.get(name, 0.0) / r, 4) if r else 0.0,
                                          p95_ms=round(p * 1000, 1) if p is not None and p == p else None))
        return HealthReport(at=time_parser.local(at, tz), services=services, shed_per_s=round(shed, 2), failing_calls={
            f'{r["metric"].get("service")} → {r["metric"].get("target")}: {r["metric"].get("outcome")}': round(float(r["value"][1]), 3)
            for r in failing})


incident_analyzer = IncidentAnalyzer()
