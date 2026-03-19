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

@app.get("/")
async def root():
    return {
        "status": "online", 
        "version": "3.5.0",
        "intelligence_era": "v3.1 Real Flow"
    }

# Los routers
from api.routers import payments, market_intel, pulse
app.include_router(payments.router, tags=["payments"])
app.include_router(market_intel.router, tags=["intelligence"])
app.include_router(pulse.router, tags=["heartbeat"])

if __name__ == "__main__":
    port = int(os.getenv("API_PORT", 8000))
    host = os.getenv("API_HOST", "0.0.0.0")
    uvicorn.run(app, host=host, port=port)
