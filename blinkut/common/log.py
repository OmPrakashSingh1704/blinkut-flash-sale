"""JSON logs on stdout. Every line carries the service name and the correlation ID."""

import json
import logging
import sys
from contextvars import ContextVar
from datetime import datetime, timezone

from .config import settings
from .singleton import Singleton

correlation_id: ContextVar[str | None] = ContextVar("correlation_id", default=None)


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        line = {
            "time": datetime.fromtimestamp(record.created, timezone.utc).isoformat(timespec="milliseconds"),
            "level": record.levelname.lower(),
            "service": settings.service_name,
            "msg": record.getMessage(),
        }
        cid = correlation_id.get()
        if cid:
            line["correlation_id"] = cid
        line.update(getattr(record, "fields", {}))
        if record.exc_info:
            line["error"] = self.formatException(record.exc_info)
        return json.dumps(line, default=str)


class Logger(metaclass=Singleton):
    def __init__(self) -> None:
        self._logger = logging.getLogger("blinkut")
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(JsonFormatter())
        self._logger.handlers = [handler]
        self._logger.propagate = False
        self._logger.setLevel(settings.log_level)

    def _log(self, level: int, msg: str, exc_info: bool = False, **fields) -> None:
        if self._logger.isEnabledFor(level):
            self._logger.log(level, msg, extra={"fields": fields}, exc_info=exc_info)

    def debug(self, msg: str, **fields) -> None:
        self._log(logging.DEBUG, msg, **fields)

    def info(self, msg: str, **fields) -> None:
        self._log(logging.INFO, msg, **fields)

    def step(self, msg: str, **fields) -> None:
        """A routine success on the purchase path (reserved, order created, charge accepted,
        webhook processed, order confirmed): several per purchase. Info, except with
        QUIET_REQUEST_LOGS (production), where at hundreds of purchases a second the lines
        cost more CPU than they are worth; failures and warnings are always logged."""
        if not settings.quiet_request_logs:
            self._log(logging.INFO, msg, **fields)

    def warning(self, msg: str, **fields) -> None:
        self._log(logging.WARNING, msg, **fields)

    def error(self, msg: str, exc_info: bool = False, **fields) -> None:
        self._log(logging.ERROR, msg, exc_info=exc_info, **fields)


log = Logger()
