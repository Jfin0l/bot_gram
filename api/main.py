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
from api.routers import payments, market_intel, pulse, system, analytics, strategy
app.include_router(payments.router, tags=["payments"])
app.include_router(market_intel.router, tags=["intelligence/v1"])
app.include_router(pulse.router, tags=["intelligence/v3"])
app.include_router(system.router, tags=["system"])
app.include_router(analytics.router, tags=["analytics"])
app.include_router(strategy.router, tags=["strategy"])


@app.get("/debug-ping")
async def debug_ping():
    return {"status": "pong", "base_dir": BASE_DIR}

# 5. Servir Frontend como estático (v3.1 Production Ready)
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse

# Resolución robusta de rutas
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
frontend_dist = os.path.join(BASE_DIR, "frontend", "dist")

import logging
logger = logging.getLogger(__name__)

# Forzamos montaje de frontend con manejo de excepciones (Alpha Robustness)
try:
    # Servir el root explícitamente para evitar 404 en /
    @app.get("/")
    async def get_index():
        if os.path.exists(os.path.join(frontend_dist, "index.html")):
            return FileResponse(
                os.path.join(frontend_dist, "index.html"),
                headers={"Cache-Control": "no-store, no-cache, must-revalidate, max-age=0"}
            )
        else:
            return {"status": "error", "message": f"index.html no encontrado en: {frontend_dist}"}
    
    # Primero montamos los assets específicos
    assets_path = os.path.join(frontend_dist, "assets")
    if os.path.exists(assets_path):
        app.mount("/assets", StaticFiles(directory=assets_path), name="assets")
        logger.info(f"Dashboard Assets montados exitosamente.")

    # Montar el resto de la carpeta frontend como fallback (Último router)
    if os.path.exists(frontend_dist):
        app.mount("/", StaticFiles(directory=frontend_dist), name="frontend")
        logger.info(f"Dashboard Frontend montado desde: {frontend_dist}")
    else:
        logger.warning(f"Frontend dist no existe: {frontend_dist}")
except Exception as e:
    logger.error(f"Fallo crítico montando frontend: {e}")

if __name__ == "__main__":
    port = int(os.getenv("API_PORT", 8000))
    host = os.getenv("API_HOST", "0.0.0.0")
    uvicorn.run(app, host=host, port=port)
