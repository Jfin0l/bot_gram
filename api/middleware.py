import os
import json

class APIKeyMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        try:
            if scope.get("path") == "/api/v1/ws/market-stream":
                print(f"[DEBUG-SCOPE] IP: {scope.get('client')}, Type: {scope.get('type')}, Path: {scope.get('path')}")
        except Exception:
            pass

        if scope["type"] not in ["http", "websocket"]:
            await self.app(scope, receive, send)
            return

        path = scope.get("path", "")
        
        # Whitelist para Frontend Estático y Endpoints públicos
        is_static = path.startswith("/assets/") or path in ["/", "/favicon.ico", "/vite.svg", "/index.html"]
        is_public_api = path in ["/api/v1/ws/market-stream", "/api/v3/pulse", "/api/v3/strategy"]
        
        if scope["type"] == "websocket":
            print(f"[WS-DEBUG] Received WebSocket connection. Path: '{path}'. is_public_api: {is_public_api}")
        
        if is_static or is_public_api:
            await self.app(scope, receive, send)
            return
            
        # El resto de /api/* requiere API KEY
        if path.startswith("/api/"):
            headers = dict(scope.get("headers", []))
            api_key = headers.get(b"x-api-key", b"").decode("utf-8")
            internal_key = os.getenv("INTERNAL_API_KEY", "fastmoney_dashboard_v3")
            
            if not api_key:
                return await self._unauthorized(send)
                
            # 1. Validación de Key
            if api_key != internal_key:
                # 2. Rate Limiting (v3.7 Security Suite)
                import time
                now = time.time()
                limit_data = _RATE_LIMITS.setdefault(api_key, {"count": 0, "reset": now + 60})
                
                if now > limit_data["reset"]:
                    limit_data["count"] = 0
                    limit_data["reset"] = now + 60
                
                limit_data["count"] += 1
                if limit_data["count"] > 30: # 30 Req/Min para usuarios externos
                    return await self._rate_limited_response(send)
                    
            if api_key != internal_key and api_key not in ["VALID_PRO_KEY"]: # Placeholder para validación real en DB
                 # Por ahora solo permitimos internal_key en alpha
                 if api_key != internal_key:
                    return await self._unauthorized(send)

        await self.app(scope, receive, send)

    async def _unauthorized(self, send):
        response = json.dumps({"detail": "Unauthorized access", "help": "Check x-api-key header"}).encode("utf-8")
        await send({
            "type": "http.response.start", "status": 403,
            "headers": [(b"content-type", b"application/json"), (b"content-length", str(len(response)).encode("utf-8"))],
        })
        await send({"type": "http.response.body", "body": response})

    async def _rate_limited_response(self, send):
        response = json.dumps({"detail": "Rate limit exceeded", "limit": "30 req/min"}).encode("utf-8")
        await send({
            "type": "http.response.start", "status": 429,
            "headers": [(b"content-type", b"application/json"), (b"content-length", str(len(response)).encode("utf-8"))],
        })
        await send({"type": "http.response.body", "body": response})

_RATE_LIMITS = {} # Key -> {count, reset}
