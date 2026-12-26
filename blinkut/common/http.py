"""App factory shared by every service, the error type, and the client for
service-to-service calls."""

import asyncio
import hmac
import json as jsonlib
import os
import random
import time
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass

import aiohttp
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, REGISTRY, CollectorRegistry, generate_latest, multiprocess

from .config import settings
from .db import db
from .log import correlation_id, log
from .ids import uuid7
from .metrics import metrics
from .redisx import redis
from .singleton import Singleton


class HttpError(Exception):
    def __init__(self, status: int, code: str, message: str | None = None, headers: dict | None = None,
                 extra: dict | None = None):
        super().__init__(message or code)
        self.status = status
        self.code = code
        self.message = message or code
        self.headers = headers or {}
        self.extra = extra or {}  # more fields for the body, e.g. alternatives on SOLD_OUT


def _target(url: str) -> str:
    """The service a URL points at: its host name ("inventory", "payment-mock", ...)."""
    host = url.split("://", 1)[-1].split("/", 1)[0]
    return host.split(":", 1)[0] or "unknown"


@dataclass(frozen=True, slots=True)
class UpstreamResponse:
    """What callers need from another service's answer, read in full."""
    status_code: int
    content: bytes
    headers: dict[str, str]  # lower-case names

    def json(self):
        return jsonlib.loads(self.content)

    def raise_for_status(self) -> None:
        """Raises UpstreamStatusError for a 4xx or 5xx answer, like httpx did."""
        if self.status_code >= 400:
            raise UpstreamStatusError(self.status_code, self.content[:200].decode("utf-8", "replace"))


class UpstreamStatusError(Exception):
    def __init__(self, status: int, body: str) -> None:
        super().__init__(f"upstream answered {status}: {body}")
        self.status = status


class ServiceClient(metaclass=Singleton):
    """The one pooled HTTP client for calls to other services. Carries the internal
    token and the correlation ID on every call.

    aiohttp rather than httpx: under load httpx's pool scans every open connection
    per request and retries a failing optional import each time, which made it
    the gateway's main CPU cost."""

    def __init__(self) -> None:
        self._client: aiohttp.ClientSession | None = None
        self._loop: asyncio.AbstractEventLoop | None = None

    @property
    def http(self) -> aiohttp.ClientSession:
        loop = asyncio.get_running_loop()
        if self._client is None or self._client.closed or self._loop is not loop:
            self._loop = loop  # a session belongs to one event loop (tests start a new one each time)
            self._client = aiohttp.ClientSession(
                connector=aiohttp.TCPConnector(limit=500, limit_per_host=0, keepalive_timeout=30, ttl_dns_cache=300),
                skip_auto_headers=("User-Agent",), raise_for_status=False)
        return self._client

    def headers(self, extra: dict | None = None) -> dict:
        send = {"x-internal-token": settings.internal_token, **(extra or {})}
        cid = correlation_id.get()
        if cid:
            send["x-correlation-id"] = cid
        return send

    async def _send(self, method: str, url: str, *, timeout: float, **kwargs) -> UpstreamResponse:
        target = _target(url)
        loop = asyncio.get_running_loop()
        started = loop.time()
        outcome = "unreachable"
        try:
            async with self.http.request(method, url, timeout=aiohttp.ClientTimeout(total=timeout), **kwargs) as r:
                body = await r.read()
                outcome = "5xx" if r.status >= 500 else "4xx" if r.status >= 400 else "ok"
                return UpstreamResponse(r.status, body, {k.lower(): v for k, v in r.headers.items()})
        except (asyncio.TimeoutError, TimeoutError):
            outcome = "timeout"
            raise
        finally:
            metrics.upstream.labels(settings.service_name, target, outcome).observe(loop.time() - started)

    async def call(self, base_url: str, path: str, *, method: str | None = None, json: object = None,
                   headers: dict | None = None, params: dict | None = None, timeout: float = 2.0) -> UpstreamResponse:
        send = self.headers(headers)
        data = None
        if json is not None:
            data = jsonlib.dumps(json, separators=(",", ":")).encode()
            send["content-type"] = "application/json"
        return await self._send(method or ("GET" if json is None else "POST"), base_url + path,
                                timeout=timeout, data=data, params=params, headers=send)

    async def post_raw(self, url: str, raw: bytes, headers: dict, *, timeout: float = 5.0,
                       internal: bool = True) -> UpstreamResponse:
        """Sends the bytes exactly as given (signed webhooks)."""
        return await self._send("POST", url, timeout=timeout, data=raw,
                                headers=self.headers(headers) if internal else headers)

    async def close(self) -> None:
        if self._client is not None and self._loop is asyncio.get_running_loop():
            await self._client.close()
        self._client = None


service_client = ServiceClient()

Task = Callable[[], Awaitable[None]]


# Always reachable without the internal token: probes, metrics and API docs.
OPEN_PATHS = frozenset({"/healthz", "/metrics", "/docs", "/docs/oauth2-redirect", "/redoc", "/openapi.json"})

# A missing or malformed header gets the same answer the service would give.
HEADER_ERRORS = {
    "idempotency-key": (400, "IDEMPOTENCY_KEY_REQUIRED", "Send an Idempotency-Key header (1 to 200 characters)"),
    "x-signature": (401, "INVALID_SIGNATURE", "Send a valid X-Signature header"),
}


def _finish_openapi(app: FastAPI, internal_auth: bool, open_paths: frozenset[str]) -> None:
    """Adjusts the generated spec to match how requests are really handled:

    - FastAPI documents a 422 "Validation Error" on every route, but bad input gets
      400 here, so that default is removed unless a route declares its own 422.
    - Internal services declare the x-internal-token header as a security scheme on
      every route that requires it."""
    original = app.openapi

    def openapi():
        if app.openapi_schema:
            return app.openapi_schema
        spec = original()
        for operations in spec.get("paths", {}).values():
            for operation in operations.values():
                responses = operation.get("responses", {})
                if responses.get("422", {}).get("description") == "Validation Error":
                    del responses["422"]
        for name in ("HTTPValidationError", "ValidationError"):
            spec.get("components", {}).get("schemas", {}).pop(name, None)
        if internal_auth:
            spec.setdefault("components", {}).setdefault("securitySchemes", {})["InternalToken"] = {
                "type": "apiKey", "in": "header", "name": "x-internal-token",
                "description": "Shared secret between services. Calls without it get 401 UNAUTHORIZED_SERVICE.",
            }
            for path, operations in spec.get("paths", {}).items():
                if path in open_paths:
                    continue
                for operation in operations.values():
                    operation["security"] = [{"InternalToken": []}]
                    operation.setdefault("responses", {})["401"] = {
                        "description": "Missing or wrong x-internal-token (UNAUTHORIZED_SERVICE)"}
        app.openapi_schema = spec
        return spec

    app.openapi = openapi


def _metrics_registry():
    """With several worker processes (PROMETHEUS_MULTIPROC_DIR set), sum the
    metrics every process wrote; otherwise this process's own registry."""
    if not os.environ.get("PROMETHEUS_MULTIPROC_DIR"):
        return REGISTRY
    registry = CollectorRegistry()
    multiprocess.MultiProcessCollector(registry)
    return registry


def queued_ms(stamp: str | None) -> float | None:
    """How long the request waited between the edge proxy receiving it and now.
    The proxy (Caddy) sets X-Request-Start to its arrival time in Unix ms and
    overwrites whatever a client sent."""
    if not stamp:
        return None
    try:
        return time.time() * 1000 - float(stamp.removeprefix("t="))
    except ValueError:
        return None


_OVERLOADED = jsonlib.dumps({"error": "OVERLOADED", "message": "Busy, retry after the given seconds"}).encode()
_UNAUTHORIZED = jsonlib.dumps({"error": "UNAUTHORIZED_SERVICE",
                               "message": "Internal route: send x-internal-token"}).encode()
_WANTED_HEADERS = (b"x-correlation-id", b"x-request-start", b"x-internal-token")


class ObserveMiddleware:
    """Plain ASGI middleware, run for every request: correlation ID, queue-time
    shedding, internal-service auth, the API-Version and correlation headers,
    RED metrics and the request log.

    Plain ASGI rather than Starlette's BaseHTTPMiddleware, which wraps every
    request in an extra task and streaming response; under load that showed up
    as a large share of each service's CPU."""

    def __init__(self, app, *, internal_auth: bool, open_paths: frozenset[str],
                 shed_on_queue_time: bool, never_shed: frozenset[str]) -> None:
        self.app = app
        self.internal_auth = internal_auth
        self.open_paths = open_paths
        self.shed_on_queue_time = shed_on_queue_time
        self.never_shed = never_shed
        self.token = settings.internal_token.encode()
        self.api_version = settings.api_version.encode()

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        found: dict[bytes, bytes] = {}
        for name, value in scope["headers"]:
            if name in _WANTED_HEADERS:
                found[name] = value
        incoming = found.get(b"x-correlation-id", b"").decode("latin-1")
        cid = incoming if incoming and len(incoming) <= 128 else str(uuid7())
        context_token = correlation_id.set(cid)
        loop = asyncio.get_running_loop()
        started = loop.time()
        path = scope["path"]
        status = 500
        shed = False
        extra = [(b"x-correlation-id", cid.encode("latin-1")), (b"api-version", self.api_version)]

        async def send_with_headers(message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
                message = {**message, "headers": [*message.get("headers", ()), *extra]}
            await send(message)

        async def reply(code: int, body: bytes, headers: list[tuple[bytes, bytes]] = ()) -> None:
            await send_with_headers({"type": "http.response.start", "status": code, "headers": [
                (b"content-type", b"application/json"), (b"content-length", str(len(body)).encode()), *headers]})
            await send({"type": "http.response.body", "body": body})

        try:
            waited = (queued_ms(found.get(b"x-request-start", b"").decode("latin-1") or None)
                      if self.shed_on_queue_time and settings.shed_queue_ms else None)
            if waited is not None and waited > settings.shed_queue_ms \
                    and path not in OPEN_PATHS and path not in self.never_shed:
                # Already waited too long: the client may have given up. Answer now, cheaply,
                # and spend the CPU on requests that can still be served in time.
                metrics.shed.labels("queue_time").inc()
                shed = True
                await reply(429, _OVERLOADED, [(b"retry-after", spread_retry_after())])
            elif self.internal_auth and path not in self.open_paths \
                    and not hmac.compare_digest(found.get(b"x-internal-token", b""), self.token):
                await reply(401, _UNAUTHORIZED)
            else:
                await self.app(scope, receive, send_with_headers)
        finally:
            route = "(shed)" if shed else getattr(scope.get("route"), "path", "unmatched")
            if route not in ("/metrics", "/healthz"):
                elapsed = loop.time() - started
                metrics.http_duration.labels(settings.service_name, scope["method"], route, str(status)).observe(elapsed)
                if not settings.quiet_request_logs or status >= 500:
                    log.info("request", method=scope["method"], route=route, status=status,
                             ms=round(elapsed * 1000, 1))
            correlation_id.reset(context_token)


def spread_retry_after(low: int = 2, high: int = 6) -> bytes:
    """Retry-After for overload: random, so refused clients come back spread over a
    few seconds instead of in one wave the next second (a retry storm)."""
    return str(random.randint(low, high)).encode()


def create_app(title: str, *, internal_auth: bool = True, use_db: bool = True,
               background: list[Task] | None = None, public_paths: frozenset[str] = frozenset(),
               description: str | None = None, shed_on_queue_time: bool = False,
               never_shed: frozenset[str] = frozenset()) -> FastAPI:
    """A FastAPI app with correlation IDs, request logs, RED metrics, health checks,
    internal-service auth and lifecycle for the shared clients.

    With internal_auth, every route requires the x-internal-token header except
    health, metrics, docs and the given public_paths (e.g. a webhook that is
    authenticated by its own signature)."""

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        if use_db:
            await db.connect()
        tasks = [asyncio.create_task(job()) for job in background or []]
        log.info("started")
        yield
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await service_client.close()
        await redis.close()
        if use_db:
            await db.close()

    app = FastAPI(title=title, version=f"{settings.api_version}.0.0", lifespan=lifespan, description=description)
    open_paths = OPEN_PATHS | public_paths
    _finish_openapi(app, internal_auth, open_paths)

    app.add_middleware(ObserveMiddleware, internal_auth=internal_auth, open_paths=open_paths,
                       shed_on_queue_time=shed_on_queue_time, never_shed=never_shed)

    @app.exception_handler(HttpError)
    async def http_error(_request: Request, err: HttpError):
        return JSONResponse({"error": err.code, "message": err.message, **err.extra},
                            status_code=err.status, headers=err.headers)

    @app.exception_handler(RequestValidationError)
    async def bad_request(_request: Request, err: RequestValidationError):
        errors = err.errors()
        for e in errors:
            loc = e.get("loc", ())
            if len(loc) == 2 and loc[0] == "header" and str(loc[1]).lower() in HEADER_ERRORS:
                status, code, message = HEADER_ERRORS[str(loc[1]).lower()]
                return JSONResponse({"error": code, "message": message}, status_code=status)
        return JSONResponse({"error": "BAD_REQUEST", "message": str(errors[:3])}, status_code=400)

    @app.exception_handler(Exception)
    async def unhandled(request: Request, _err: Exception):
        log.error("unhandled error", exc_info=True, path=request.url.path)
        return JSONResponse({"error": "INTERNAL", "correlation_id": correlation_id.get()}, status_code=500)

    @app.get("/healthz", include_in_schema=False)
    async def healthz():
        return {"ok": True}

    @app.get("/metrics", include_in_schema=False)
    async def prometheus_metrics():
        return Response(generate_latest(_metrics_registry()), media_type=CONTENT_TYPE_LATEST)

    return app


def current_user(request: Request) -> str:
    """The caller's user id. The gateway sets it after checking the JWT."""
    uid = request.headers.get("x-user-id")
    if not uid:
        raise HttpError(401, "UNAUTHENTICATED")
    return uid
