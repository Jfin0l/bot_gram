from contextlib import asynccontextmanager
import logging
import os
from typing import List

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
import uvicorn

try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    pass

from api.middleware import APIKeyMiddleware

logger = logging.getLogger(__name__)

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
frontend_dist = os.path.join(BASE_DIR, "frontend", "dist")

DEFAULT_CORS_ORIGINS = [
    "http://localhost:5173",
    "http://127.0.0.1:5173",
    "http://localhost:8000",
    "http://127.0.0.1:8000",
]


def get_cors_origins() -> List[str]:
    """Lee CORS_ALLOWED_ORIGINS desde .env (lista separada por comas)."""
    raw = os.getenv("CORS_ALLOWED_ORIGINS", "").strip()
    if not raw:
        return list(DEFAULT_CORS_ORIGINS)
    origins = [o.strip() for o in raw.split(",") if o.strip()]
    return origins or list(DEFAULT_CORS_ORIGINS)


@asynccontextmanager
async def lifespan(app: FastAPI):
    from core.user_db import init_user_db
    from api.routers.market_intel import setup_api_callbacks
    init_user_db()
    setup_api_callbacks()
    yield


def create_app() -> FastAPI:
    application = FastAPI(
        title="bot_gram API v5.0",
        description="Interfaz de Inteligencia de Mercado en Tiempo Real para FastMoney Dashboard",
        version="5.0.0",
        lifespan=lifespan,
    )

    cors_origins = get_cors_origins()
    allow_creds = "*" not in cors_origins

    # APIKeyMiddleware dentro de CORSMiddleware para asegurar preflight OPTIONS y headers CORS en errores
    application.add_middleware(APIKeyMiddleware)
    application.add_middleware(
        CORSMiddleware,
        allow_origins=cors_origins,
        allow_credentials=allow_creds,
        allow_methods=["GET", "POST", "OPTIONS"],
        allow_headers=["Content-Type", "X-API-Key", "Authorization"],
    )

    from api.routers import payments, market_intel, pulse, system, analytics, strategy, commands_viz
    application.include_router(payments.router, tags=["payments"])
    application.include_router(market_intel.router, tags=["intelligence/v1"])
    application.include_router(pulse.router, tags=["intelligence/v3"])
    application.include_router(system.router, tags=["system"])
    application.include_router(analytics.router, tags=["analytics"])
    application.include_router(strategy.router, tags=["strategy"])
    application.include_router(commands_viz.router, tags=["intelligence/viz"])

    @application.get("/health", tags=["system"])
    async def health_check():
        """Healthcheck público (exento de X-API-Key)."""
        return {
            "status": "ok",
            "service": "fastmoney-api",
            "version": application.version,
        }

    @application.get("/debug-ping")
    async def debug_ping():
        return {"status": "pong", "base_dir": BASE_DIR}

    try:
        @application.get("/")
        async def get_index():
            index_file = os.path.join(frontend_dist, "index.html")
            if os.path.exists(index_file):
                return FileResponse(
                    index_file,
                    headers={"Cache-Control": "no-store, no-cache, must-revalidate, max-age=0"},
                )
            return {"status": "error", "message": f"index.html no encontrado en: {frontend_dist}"}

        assets_path = os.path.join(frontend_dist, "assets")
        if os.path.exists(assets_path):
            application.mount("/assets", StaticFiles(directory=assets_path), name="assets")
            logger.info("Dashboard Assets montados exitosamente.")

        if os.path.exists(frontend_dist):
            application.mount("/", StaticFiles(directory=frontend_dist), name="frontend")
            logger.info(f"Dashboard Frontend montado desde: {frontend_dist}")
        else:
            logger.warning(f"Frontend dist no existe: {frontend_dist}")
    except Exception as e:
        logger.error(f"Fallo crítico montando frontend: {e}")

    return application


app = create_app()

if __name__ == "__main__":
    port = int(os.getenv("API_PORT", 8000))
    host = os.getenv("API_HOST", "0.0.0.0")
    uvicorn.run(app, host=host, port=port)
