from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
import os
import uvicorn
from contextlib import asynccontextmanager

# Tip: Lifespan para manejo de inicios y cierres si fuera necesario
@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup: Inicializar puente de datos con RamWindow
    from api.routers.market_intel import setup_api_callbacks
    setup_api_callbacks()
    yield
    # Shutdown: Limpieza aquí

app = FastAPI(
    title="bot_gram API v3.5",
    description="Interfaz de Inteligencia de Mercado en Tiempo Real para FastMoney Dashboard",
    version="3.5.0",
    lifespan=lifespan
)

# Configuración de CORS para Fase ALPHA (VPS IP)
# En producción, restringir a los dominios autorizados
origins = ["*"] 
# Placeholder para restricción post-alpha:
# origins = ["https://dashboard.fastmoney.bot"]

from api.middleware import APIKeyMiddleware

app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["*"],
)
app.add_middleware(APIKeyMiddleware)

# Los routers
from api.routers import payments, market_intel, pulse
app.include_router(payments.router, tags=["payments"])
app.include_router(market_intel.router, tags=["intelligence"])
app.include_router(pulse.router, tags=["heartbeat"])

# 5. Servir Frontend como estático (v3.1 Production Ready)
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse

# Si existe la carpeta dist, la servimos
frontend_dist = os.path.join(os.path.dirname(os.path.dirname(__file__)), "frontend", "dist")
if os.path.exists(frontend_dist):
    app.mount("/assets", StaticFiles(directory=os.path.join(frontend_dist, "assets")), name="assets")
    
    @app.get("/{full_path:path}")
    async def serve_frontend(full_path: str):
        # Excluir rutas de la API de la captura del frontend
        if full_path.startswith("api/") or full_path.startswith("ws/"):
            # Esto no debería ocurrir normalmente por el orden de los routers, 
            # pero es una capa extra de seguridad.
            return None
        
        index_path = os.path.join(frontend_dist, "index.html")
        if os.path.exists(index_path):
            return FileResponse(index_path)
        return {"error": "Frontend not built. Run 'npm run build' in /frontend directory."}

if __name__ == "__main__":
    port = int(os.getenv("API_PORT", 8000))
    host = os.getenv("API_HOST", "0.0.0.0")
    uvicorn.run(app, host=host, port=port)
