from fastapi import Request, HTTPException
from starlette.middleware.base import BaseHTTPMiddleware
import os

class APIKeyMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        # Excluir la raíz y los websockets de la validación simple si es necesario
        allowed_paths = [
            "/", 
            "/api/v1/ws/market-stream",
            "/api/v3/pulse", # Permitir pulso para el dashboard sin auth manual (GET)
        ]
        
        if request.url.path in allowed_paths:
            return await call_next(request)
            
        api_key = request.headers.get("X-API-KEY")
        internal_key = os.getenv("INTERNAL_API_KEY", "fastmoney_dashboard_v3")
        
        if not api_key or api_key != internal_key:
            from fastapi.responses import JSONResponse
            return JSONResponse(
                status_code=403, 
                content={"detail": "Unauthorized access"}
            )
            
        response = await call_next(request)
        return response
