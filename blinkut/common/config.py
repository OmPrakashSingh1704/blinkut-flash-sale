import os

from .singleton import Singleton


def _str(key: str, default: str) -> str:
    return os.environ.get(key) or default


def _float(key: str, default: float) -> float:
    raw = os.environ.get(key)
    return default if raw in (None, "") else float(raw)


def _int(key: str, default: int) -> int:
    return int(_float(key, default))


def _flag(key: str) -> bool:
    return os.environ.get(key, "").lower() in ("1", "true", "yes", "on")


class Settings(metaclass=Singleton):
    """Every setting, read from the environment once. See .env.example."""

    def __init__(self) -> None:
        self.service_name = _str("SERVICE_NAME", "unknown")
        self.log_level = _str("LOG_LEVEL", "INFO").upper()
        self.quiet_request_logs = _flag("QUIET_REQUEST_LOGS")

        # Infrastructure
        self.database_url = _str("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/blinkut")
        self.pg_pool_max = _int("PG_POOL_MAX", 20)
        self.pg_command_timeout_s = _int("PG_COMMAND_TIMEOUT_S", 10)
        self.redis_url = _str("REDIS_URL", "redis://localhost:6379/0")
        self.redis_timeout_s = _float("REDIS_TIMEOUT_S", 0.5)
        # The war room's map tiles (CARTO basemaps). Optional; sent to browsers, so not a secret.
        self.carto_api_key = os.environ.get("CARTO_API_KEY", "")

        # Service addresses and secrets
        self.catalog_url = _str("CATALOG_URL", "http://localhost:3001")
        self.inventory_url = _str("INVENTORY_URL", "http://localhost:3002")
        self.checkout_url = _str("CHECKOUT_URL", "http://localhost:3003")
        self.payment_url = _str("PAYMENT_URL", "http://localhost:3004")
        self.internal_token = _str("INTERNAL_TOKEN", "dev-internal-token")
        self.jwt_secret = _str("JWT_SECRET", "dev-jwt-secret-change-me")
        self.jwt_ttl_seconds = _int("JWT_TTL_SECONDS", 7 * 24 * 3600)
        self.webhook_secret = _str("WEBHOOK_SECRET", "whsec_aiopen_r2_test")
        self.eval_enabled = _flag("EVAL_ENABLED")

        # API versioning
        self.api_version = "1"
        self.supported_api_versions = ("1",)
        self.event_schema_versions = (1,)

        # Events
        self.outbox_batch = _int("OUTBOX_BATCH", 200)
        # Events kept per stream (approximately). It has to fit in Redis's memory (about
        # 600 bytes an event: 200,000 is ~120 MB) and bounds how far a stopped consumer can
        # fall behind (~4 minutes of a 200-checkouts/s sale) before it misses events. Every
        # event also stays in its service's outbox table in Postgres.
        self.stream_maxlen = _int("STREAM_MAXLEN", 200_000)
        self.max_deliveries = _int("MAX_DELIVERIES", 5)
        self.retry_idle_ms = _int("RETRY_IDLE_MS", 5_000)

        # Inventory
        self.reservation_ttl_seconds = _float("RESERVATION_TTL_SECONDS", 120)
        self.max_qty_per_reservation = _int("MAX_QTY_PER_RESERVATION", 10)
        self.sweep_interval_s = _float("SWEEP_INTERVAL_S", 1)

        # Catalog
        # A store's pages are retired at once by a version bump on every stock change, so
        # this TTL only bounds staleness if a bump is lost. At 2 s, 500 busy stores meant
        # ~126 needless rebuilds a second, which crowded out reserves under load.
        self.catalog_cache_ttl_ms = _int("CATALOG_CACHE_TTL_MS", 15_000)
        self.catalog_max_page = _int("CATALOG_MAX_PAGE", 200)
        self.default_price_paise = _int("DEFAULT_PRICE_PAISE", 9900)

        # Checkout
        self.payment_timeout_seconds = _float("PAYMENT_TIMEOUT_SECONDS", 60)
        self.hold_margin_seconds = _float("HOLD_MARGIN_SECONDS", 120)
        self.saga_sweep_interval_s = _float("SAGA_SWEEP_INTERVAL_S", 2)

        # Gateway
        self.user_rate_per_s = _float("USER_RATE_PER_S", 20)
        self.user_burst = _float("USER_BURST", 40)
        self.flash_admit_per_s = _float("FLASH_ADMIT_PER_S", 2_000)
        self.flash_admit_burst = _float("FLASH_ADMIT_BURST", 2_000)
        self.max_inflight = _int("MAX_INFLIGHT", 800)
        # Shed a request that waited longer than this before the gateway got to it
        # (needs the proxy's X-Request-Start stamp). 0 turns it off.
        self.shed_queue_ms = _int("SHED_QUEUE_MS", 500)

        # Ops copilot (MCP server)
        self.prometheus_url = _str("PROMETHEUS_URL", "http://localhost:9090")
        self.loki_url = _str("LOKI_URL", "http://localhost:3100")
        self.ops_token = _str("OPS_TOKEN", "")  # required for the HTTP transport
        self.ops_timezone = _str("OPS_TIMEZONE", "Asia/Kolkata")  # how "20:03" in a question is read

        # Payment mock
        self.pay_fail_rate = _float("PAY_FAIL_RATE", 0.1)
        self.pay_drop_rate = _float("PAY_DROP_RATE", 0.02)
        self.pay_duplicate_rate = _float("PAY_DUPLICATE_RATE", 0.1)
        self.pay_min_delay_s = _float("PAY_MIN_DELAY_S", 0.5)
        self.pay_max_delay_s = _float("PAY_MAX_DELAY_S", 3.0)


settings = Settings()
