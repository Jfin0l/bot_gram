import hmac
import json
import os
import time
from typing import Dict, Set, Tuple
from urllib.parse import parse_qs

from core import user_db

# Bucket ligero en memoria por IP: ip -> {"count": int, "reset": float}
_IP_RATE_LIMITS: Dict[str, dict] = {}

# Throttle ligero en memoria para telemetría web: (user_id, path) -> last_logged_monotonic
_WEB_USAGE_THROTTLE: Dict[Tuple[str, str], float] = {}
DEFAULT_WEB_USAGE_LOG_INTERVAL_SECONDS = 300.0

_STATIC_EXACT_PATHS = {
    "/",
    "/index.html",
    "/favicon.ico",
    "/vite.svg",
    "/manifest.json",
    "/robots.txt",
}


def reset_rate_limits() -> None:
    """Limpia los contadores de rate limit y throttle web en memoria (útil para tests)."""
    _IP_RATE_LIMITS.clear()
    _WEB_USAGE_THROTTLE.clear()


def _get_web_usage_log_interval() -> float:
    try:
        val = float(os.getenv("WEB_USAGE_LOG_INTERVAL_SECONDS", str(DEFAULT_WEB_USAGE_LOG_INTERVAL_SECONDS)))
        return max(1.0, val)
    except ValueError:
        return DEFAULT_WEB_USAGE_LOG_INTERVAL_SECONDS


def _should_log_web_usage(user_id: str, path: str, now: float | None = None) -> bool:
    """Permite registrar como máximo 1 evento por (user_id, path) cada 5 minutos."""
    ts = time.monotonic() if now is None else now
    interval = _get_web_usage_log_interval()

    if len(_WEB_USAGE_THROTTLE) > 5000:
        expired = [k for k, last_ts in _WEB_USAGE_THROTTLE.items() if (ts - last_ts) >= interval]
        for k in expired:
            _WEB_USAGE_THROTTLE.pop(k, None)

    key = (str(user_id), str(path))
    last_logged = _WEB_USAGE_THROTTLE.get(key)
    if last_logged is not None and (ts - last_logged) < interval:
        return False

    _WEB_USAGE_THROTTLE[key] = ts
    return True


def get_allowed_api_keys() -> Set[str]:
    """Obtiene el conjunto de claves API válidas desde variables de entorno."""
    keys: Set[str] = set()

    primary = os.getenv("API_KEY", "").strip()
    if primary:
        keys.add(primary)

    extra = os.getenv("API_KEYS", "").strip()
    if extra:
        for item in extra.split(","):
            cleaned = item.strip()
            if cleaned:
                keys.add(cleaned)

    internal = os.getenv("INTERNAL_API_KEY", "").strip()
    if internal:
        keys.add(internal)
    elif not keys:
        keys.add("fastmoney_dashboard_v3")

    return keys


def _is_valid_api_key(candidate: str, valid_keys: Set[str]) -> bool:
    if not candidate:
        return False
    return any(hmac.compare_digest(candidate, k) for k in valid_keys)


def _get_rate_limit_per_min() -> int:
    try:
        val = int(os.getenv("API_RATE_LIMIT_PER_MIN", "120"))
        return max(1, val)
    except ValueError:
        return 120


def _extract_client_ip(scope) -> str:
    headers = dict(scope.get("headers", []))
    xff = headers.get(b"x-forwarded-for", b"").decode("utf-8", errors="ignore").strip()
    if xff:
        return xff.split(",")[0].strip()
    client = scope.get("client")
    if client and len(client) >= 1 and client[0]:
        return str(client[0])
    return "unknown"


def _is_direct_loopback(scope) -> bool:
    """Retorna True solo para tráfico directo desde 127.0.0.1/::1 sin X-Forwarded-For."""
    headers = dict(scope.get("headers", []))
    if headers.get(b"x-forwarded-for", b"").strip():
        return False
    client = scope.get("client")
    if not client or not client[0]:
        return False
    return str(client[0]) in ("127.0.0.1", "::1", "localhost")


def _is_public_path(path: str) -> bool:
    """Determina si una ruta está exenta de autenticación por API Key."""
    if path == "/health" or path == "/webhook-ttpay":
        return True
    if path in _STATIC_EXACT_PATHS or path.startswith("/assets/"):
        return True
    if not path.startswith("/api/") and path != "/debug-ping":
        return True
    return False


class APIKeyMiddleware:
    """Middleware ASGI para autenticación X-API-Key y rate limiting en memoria por IP."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        scope_type = scope.get("type")
        if scope_type not in ("http", "websocket"):
            await self.app(scope, receive, send)
            return

        if scope_type == "http" and scope.get("method", "").upper() == "OPTIONS":
            await self.app(scope, receive, send)
            return

        path = scope.get("path", "")
        if _is_public_path(path):
            await self.app(scope, receive, send)
            return

        headers = dict(scope.get("headers", []))
        api_key = headers.get(b"x-api-key", b"").decode("utf-8", errors="ignore").strip()

        if scope_type == "websocket" and not api_key:
            qs = parse_qs(scope.get("query_string", b"").decode("utf-8", errors="ignore"))
            api_key = (qs.get("api_key", [""])[0] or "").strip()

        valid_keys = get_allowed_api_keys()
        is_local_internal_pulse = (
            scope_type == "http"
            and path == "/api/v3/pulse/internal"
            and _is_direct_loopback(scope)
        )
        is_authenticated_internal_push = (
            scope_type == "http"
            and path == "/api/v3/pulse/internal"
            and _is_valid_api_key(api_key, valid_keys)
        )

        # Permitir tráfico loopback directo en /api/v3/pulse/internal sin bloquear ni limitar al worker local
        if is_local_internal_pulse or is_authenticated_internal_push:
            await self.app(scope, receive, send)
            return

        if scope_type == "http":
            client_ip = _extract_client_ip(scope)
            limit = _get_rate_limit_per_min()
            now = time.time()

            if len(_IP_RATE_LIMITS) > 5000:
                expired = [ip for ip, rec in _IP_RATE_LIMITS.items() if now > rec["reset"]]
                for ip in expired:
                    _IP_RATE_LIMITS.pop(ip, None)

            bucket = _IP_RATE_LIMITS.get(client_ip)
            if bucket is None or now >= bucket["reset"]:
                bucket = {"count": 0, "reset": now + 60.0}
                _IP_RATE_LIMITS[client_ip] = bucket

            bucket["count"] += 1
            if bucket["count"] > limit:
                retry_after = max(1, int(bucket["reset"] - now))
                return await self._rate_limited_response(send, limit, retry_after)

        is_master_key = _is_valid_api_key(api_key, valid_keys)
        token_user_id = None
        if not is_master_key:
            token_user_id = user_db.validate_web_token(api_key)

        if not is_master_key and not token_user_id:
            if scope_type == "websocket":
                await send({"type": "websocket.close", "code": 1008})
                return
            return await self._unauthorized(send)

        if token_user_id:
            scope["user_id"] = token_user_id
            started = time.monotonic()
            try:
                await self.app(scope, receive, send)
            finally:
                if _should_log_web_usage(token_user_id, path):
                    elapsed = round(time.monotonic() - started, 4)
                    user_db.log_usage(
                        user_id=token_user_id,
                        command=f"WEB:{path}",
                        result="WEB_OK",
                        response_time=elapsed,
                        details={
                            "source": "web",
                            "path": path,
                            "method": scope.get("method", "WS"),
                        },
                    )
            return

        await self.app(scope, receive, send)

    async def _unauthorized(self, send):
        payload = json.dumps({
            "detail": "Unauthorized: invalid or missing X-API-Key header"
        }).encode("utf-8")
        await send({
            "type": "http.response.start",
            "status": 401,
            "headers": [
                (b"content-type", b"application/json"),
                (b"content-length", str(len(payload)).encode("utf-8")),
            ],
        })
        await send({"type": "http.response.body", "body": payload})

    async def _rate_limited_response(self, send, limit: int, retry_after: int):
        payload = json.dumps({
            "detail": "Rate limit exceeded",
            "limit_per_minute": limit,
            "retry_after_seconds": retry_after,
        }).encode("utf-8")
        await send({
            "type": "http.response.start",
            "status": 429,
            "headers": [
                (b"content-type", b"application/json"),
                (b"retry-after", str(retry_after).encode("utf-8")),
                (b"content-length", str(len(payload)).encode("utf-8")),
            ],
        })
        await send({"type": "http.response.body", "body": payload})
