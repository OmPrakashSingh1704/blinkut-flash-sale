"""Where the copilot reads from: Prometheus (metrics), Loki (logs), and how it
reads times people type ("20:03", "-15m", ISO)."""

import asyncio
import json
import re
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import aiohttp

from ..common.config import settings
from ..common.singleton import Singleton


class TimeParser(metaclass=Singleton):
    """Turns what a person types into an aware datetime.

    Accepts: "now", relative ("-15m", "-2h"), a clock time ("20:03", "20:03:30",
    "8:03 pm"), a date and time ("2026-12-26 20:03"), ISO 8601 with or without an
    offset, or Unix seconds. Times without an offset are in the ops timezone. A
    bare clock time means the most recent such moment (today, or yesterday if
    that is still ahead)."""

    CLOCK = re.compile(r"^(\d{1,2}):(\d{2})(?::(\d{2}))?\s*(am|pm)?$", re.I)
    RELATIVE = re.compile(r"^-(\d+)\s*([smhd])$")

    def zone(self, tz: str | None = None) -> ZoneInfo:
        return ZoneInfo(tz or settings.ops_timezone)

    def parse(self, text: str | None, tz: str | None = None, now: datetime | None = None) -> datetime:
        zone = self.zone(tz)
        now = (now or datetime.now(timezone.utc)).astimezone(zone)
        value = (text or "now").strip().lower()
        if value == "now":
            return now
        if m := self.RELATIVE.match(value):
            unit = {"s": "seconds", "m": "minutes", "h": "hours", "d": "days"}[m.group(2)]
            return now - timedelta(**{unit: int(m.group(1))})
        if m := self.CLOCK.match(value):
            hour, minute, second, half = int(m.group(1)), int(m.group(2)), int(m.group(3) or 0), m.group(4)
            if half:
                hour = hour % 12 + (12 if half == "pm" else 0)
            moment = now.replace(hour=hour, minute=minute, second=second, microsecond=0)
            return moment - timedelta(days=1) if moment > now else moment
        if re.fullmatch(r"\d{9,11}(\.\d+)?", value):
            return datetime.fromtimestamp(float(value), timezone.utc).astimezone(zone)
        moment = datetime.fromisoformat(value.upper().replace("Z", "+00:00"))
        return moment if moment.tzinfo else moment.replace(tzinfo=zone)

    def local(self, moment: datetime | None, tz: str | None = None) -> str | None:
        return moment.astimezone(self.zone(tz)).strftime("%Y-%m-%d %H:%M:%S %Z") if moment else None


class SourceUnavailable(RuntimeError):
    """Prometheus or Loki could not answer."""


class _Http(metaclass=Singleton):
    """A small client of its own: these calls go to Prometheus and Loki, not to
    our services, so they carry no internal token."""

    def __init__(self) -> None:
        self._session: aiohttp.ClientSession | None = None
        self._loop: asyncio.AbstractEventLoop | None = None

    def session(self) -> aiohttp.ClientSession:
        loop = asyncio.get_running_loop()
        if self._session is None or self._session.closed or self._loop is not loop:
            self._loop = loop
            self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20))
        return self._session

    async def get_json(self, url: str, params: dict) -> dict:
        try:
            async with self.session().get(url, params=params) as r:
                body = await r.json(content_type=None)
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as err:
            raise SourceUnavailable(f"{url.split('/api/')[0]} is unreachable: {err or type(err).__name__}") from err
        if r.status >= 400:
            detail = body.get("error") or body.get("message") if isinstance(body, dict) else body
            raise ValueError(f"query rejected ({r.status}): {detail}")
        return body


class PrometheusSource(metaclass=Singleton):
    def __init__(self) -> None:
        self.http = _Http()

    async def instant(self, query: str, at: datetime | None = None) -> list[dict]:
        params = {"query": query, **({"time": at.timestamp()} if at else {})}
        body = await self.http.get_json(f"{settings.prometheus_url}/api/v1/query", params)
        return body["data"]["result"]

    async def range(self, query: str, start: datetime, end: datetime, step_s: int = 15) -> list[dict]:
        body = await self.http.get_json(f"{settings.prometheus_url}/api/v1/query_range", {
            "query": query, "start": start.timestamp(), "end": end.timestamp(), "step": step_s})
        return body["data"]["result"]

    async def rules(self) -> list[dict]:
        """Alerting rule groups, each rule with its current alerts."""
        body = await self.http.get_json(f"{settings.prometheus_url}/api/v1/rules", {"type": "alert"})
        return body["data"]["groups"]

    @staticmethod
    def scalar(result: list[dict], default: float = 0.0) -> float:
        if not result:
            return default
        value = float(result[0]["value"][1])
        return default if value != value else value  # NaN -> default


class LokiSource(metaclass=Singleton):
    SAFE_LABEL = re.compile(r"^[a-z0-9_.*|-]+$")

    def __init__(self) -> None:
        self.http = _Http()

    @staticmethod
    def quote(text: str) -> str:
        """A LogQL string literal."""
        return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'

    def selector(self, service: str | None = None, level: str | None = None) -> str:
        parts = []
        for name, value in (("service", service), ("level", level)):
            if value:
                if not self.SAFE_LABEL.match(value):
                    raise ValueError(f"bad {name}: {value!r}")
                parts.append(f'{name}=~"{value}"')
        return "{" + (", ".join(parts) or 'service=~".+"') + "}"

    async def lines(self, query: str, start: datetime, end: datetime, limit: int = 500,
                    direction: str = "backward") -> list[dict]:
        body = await self.http.get_json(f"{settings.loki_url}/loki/api/v1/query_range", {
            "query": query, "start": int(start.timestamp() * 1e9), "end": int(end.timestamp() * 1e9),
            "limit": limit, "direction": direction})
        out = []
        for stream in body["data"]["result"]:
            labels = stream["stream"]
            for ts, line in stream["values"]:
                try:
                    parsed: dict | str = json.loads(line)
                except ValueError:
                    parsed = line
                out.append({"ts": int(ts), "service": labels.get("service", "?"),
                            "level": labels.get("level", "?"), "line": parsed})
        out.sort(key=lambda item: item["ts"], reverse=direction == "backward")
        return out


time_parser = TimeParser()
prometheus = PrometheusSource()
loki = LokiSource()
