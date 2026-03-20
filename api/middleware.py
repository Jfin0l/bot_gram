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
        is_public_api = path in ["/api/v1/ws/market-stream", "/api/v3/pulse"]
        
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
            
            if not api_key or api_key != internal_key:
                if scope["type"] == "http":
                    response = json.dumps({"detail": "Unauthorized access"}).encode("utf-8")
                    await send({
                        "type": "http.response.start",
                        "status": 403,
                        "headers": [
                            (b"content-type", b"application/json"),
                            (b"content-length", str(len(response)).encode("utf-8"))
                        ],
                    })
                    await send({
                        "type": "http.response.body",
                        "body": response,
                    })
                elif scope["type"] == "websocket":
                    await send({"type": "websocket.close", "code": 1008})
                return
        
        await self.app(scope, receive, send)
