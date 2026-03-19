from fastapi import Request, HTTPException
from starlette.middleware.base import BaseHTTPMiddleware
import os

class APIKeyMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        if request.scope["type"] == "websocket":
            return await call_next(request)
            
        path = request.url.path
        
        # Whitelist para Frontend Estático y Endpoints públicos
        is_static = path.startswith("/assets/") or path in ["/", "/favicon.ico", "/vite.svg", "/index.html"]
        is_public_api = path in ["/api/v1/ws/market-stream", "/api/v3/pulse"]
        
        if is_static or is_public_api:
            return await call_next(request)
            
        # El resto de /api/* requiere API KEY
        if path.startswith("/api/"):
            api_key = request.headers.get("X-API-KEY")
            internal_key = os.getenv("INTERNAL_API_KEY", "fastmoney_dashboard_v3")
            
            if not api_key or api_key != internal_key:
                from fastapi.responses import JSONResponse
                return JSONResponse(
                    status_code=403, 
                    content={"detail": "Unauthorized access"}
                )
        
        return await call_next(request)
