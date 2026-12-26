"""App factory shared by every service, the error type, and the client for
service-to-service calls."""

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from .config import settings
from .db import db
from .log import correlation_id, log
from .metrics import metrics
from .redisx import redis
from .singleton import Singleton


class HttpError(Exception):
    def __init__(self, status: int, code: str, message: str | None = None, headers: dict | None = None):
        super().__init__(message or code)
        self.status = status
        self.code = code
        self.message = message or code
        self.headers = headers or {}


class ServiceClient(metaclass=Singleton):
    """The one pooled HTTP client for calls to other services. Carries the internal
    token and the correlation ID on every call."""

    def __init__(self) -> None:
        self._client: httpx.AsyncClient | None = None

    @property
    def http(self) -> httpx.AsyncClient:
        if self._client is None or self._client.is_closed:
            self._client = httpx.AsyncClient(limits=httpx.Limits(max_connections=500, max_keepalive_connections=200))
        return self._client

    def headers(self, extra: dict | None = None) -> dict:
        send = {"x-internal-token": settings.internal_token, **(extra or {})}
        cid = correlation_id.get()
        if cid:
            send["x-correlation-id"] = cid
        return send

    async def call(self, base_url: str, path: str, *, method: str | None = None, json: object = None,
                   headers: dict | None = None, params: dict | None = None, timeout: float = 2.0) -> httpx.Response:
        return await self.http.request(method or ("GET" if json is None else "POST"), base_url + path,
                                       json=json, params=params, headers=self.headers(headers), timeout=timeout)

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None


service_client = ServiceClient()

Task = Callable[[], Awaitable[None]]


def create_app(title: str, *, internal_auth: bool = True, use_db: bool = True,
               background: list[Task] | None = None) -> FastAPI:
    """A FastAPI app with correlation IDs, request logs, RED metrics, health checks,
    internal-service auth and lifecycle for the shared clients."""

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

    app = FastAPI(title=title, version=f"{settings.api_version}.0.0", lifespan=lifespan)

    @app.middleware("http")
    async def observe(request: Request, call_next):
        incoming = request.headers.get("x-correlation-id")
        cid = incoming if incoming and len(incoming) <= 128 else str(uuid.uuid4())
        token = correlation_id.set(cid)
        loop = asyncio.get_running_loop()
        started = loop.time()
        status = 500
        try:
            if internal_auth and request.url.path.startswith("/internal/") \
                    and request.headers.get("x-internal-token") != settings.internal_token:
                response = JSONResponse({"error": "UNAUTHORIZED_SERVICE"}, status_code=401)
            else:
                response = await call_next(request)
            status = response.status_code
            response.headers["x-correlation-id"] = cid
            response.headers["api-version"] = settings.api_version
            return response
        finally:
            route = getattr(request.scope.get("route"), "path", "unmatched")
            if route not in ("/metrics", "/healthz"):
                elapsed = loop.time() - started
                metrics.http_duration.labels(settings.service_name, request.method, route, str(status)).observe(elapsed)
                if not settings.quiet_request_logs or status >= 500:
                    log.info("request", method=request.method, route=route, status=status,
                             ms=round(elapsed * 1000, 1))
            correlation_id.reset(token)

    @app.exception_handler(HttpError)
    async def http_error(_request: Request, err: HttpError):
        return JSONResponse({"error": err.code, "message": err.message}, status_code=err.status, headers=err.headers)

    @app.exception_handler(RequestValidationError)
    async def bad_request(_request: Request, err: RequestValidationError):
        return JSONResponse({"error": "BAD_REQUEST", "message": str(err.errors()[:3])}, status_code=400)

    @app.exception_handler(Exception)
    async def unhandled(request: Request, _err: Exception):
        log.error("unhandled error", exc_info=True, path=request.url.path)
        return JSONResponse({"error": "INTERNAL", "correlation_id": correlation_id.get()}, status_code=500)

    @app.get("/healthz", include_in_schema=False)
    async def healthz():
        return {"ok": True}

    @app.get("/metrics", include_in_schema=False)
    async def prometheus_metrics():
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app


def current_user(request: Request) -> str:
    """The caller's user id. The gateway sets it after checking the JWT."""
    uid = request.headers.get("x-user-id")
    if not uid:
        raise HttpError(401, "UNAUTHENTICATED")
    return uid
