"""Client tokens (HS256 JWT) and payment webhook signatures."""

import base64
import hashlib
import hmac
import json
import time

from .config import settings
from .singleton import Singleton


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def _unb64(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


class TokenService(metaclass=Singleton):
    def _sign(self, message: str) -> bytes:
        return hmac.new(settings.jwt_secret.encode(), message.encode(), hashlib.sha256).digest()

    def issue(self, user_id: str, ttl_seconds: int | None = None) -> str:
        now = int(time.time())
        ttl = settings.jwt_ttl_seconds if ttl_seconds is None else ttl_seconds
        head = _b64(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode())
        body = _b64(json.dumps({"sub": user_id, "iat": now, "exp": now + ttl}, separators=(",", ":")).encode())
        return f"{head}.{body}.{_b64(self._sign(f'{head}.{body}'))}"

    def verify(self, token: str) -> str | None:
        """Returns the user id, or None if the token is invalid or expired."""
        try:
            head, body, sig = token.split(".")
            if not hmac.compare_digest(self._sign(f"{head}.{body}"), _unb64(sig)):
                return None
            if json.loads(_unb64(head)).get("alg") != "HS256":
                return None
            claims = json.loads(_unb64(body))
            if not isinstance(claims.get("sub"), str) or claims.get("exp", 0) < time.time():
                return None
            return claims["sub"]
        except (ValueError, TypeError):
            return None


class WebhookSigner(metaclass=Singleton):
    """X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>"""

    tolerance_seconds = 300

    def _digest(self, t: int, raw_body: bytes, secret: str | None) -> str:
        key = (secret or settings.webhook_secret).encode()
        return hmac.new(key, f"{t}.".encode() + raw_body, hashlib.sha256).hexdigest()

    def sign(self, raw_body: bytes, timestamp: int | None = None, secret: str | None = None) -> str:
        t = int(time.time()) if timestamp is None else timestamp
        return f"t={t},v1={self._digest(t, raw_body, secret)}"

    def verify(self, header: str | None, raw_body: bytes, secret: str | None = None) -> bool:
        if not header:
            return False
        parts: dict[str, str] = {}
        for piece in header.split(","):
            key, _, value = piece.strip().partition("=")
            parts.setdefault(key, value)
        try:
            t = int(parts.get("t", ""))
        except ValueError:
            return False
        if abs(time.time() - t) > self.tolerance_seconds:
            return False
        return hmac.compare_digest(self._digest(t, raw_body, secret), parts.get("v1", ""))


tokens = TokenService()
webhook_signer = WebhookSigner()
