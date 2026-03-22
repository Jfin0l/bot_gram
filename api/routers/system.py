from fastapi import APIRouter
from datetime import datetime, timezone
from core.ram_window import get_global

router = APIRouter(prefix="/api/v3/system")

@router.get("/pulse-meta")
async def get_system_pulse_meta():
    """
    Endpoint de Telemetría de Salud (v3.7).
    Rastrea el rendimiento del Worker y la integridad de la ingesta de datos.
    Ideal para agentes MCP de monitoreo.
    """
    rw = get_global()
    stats = rw.performance_stats if rw else {}
    
    return {
        "status": "healthy" if stats.get("failed_scrapes", 0) < 5 else "degraded",
        "description": "Métricas de rendimiento del motor de ingesta P2P.",
        "uptime_start": stats.get("start_time"),
        "telemetry": {
            "total_scrapes": stats.get("total_scrapes", 0),
            "failed_scrapes": stats.get("failed_scrapes", 0),
            "success_rate": round(100 - (stats.get("failed_scrapes", 0) / max(1, stats.get("total_scrapes", 0)) * 100), 2),
            "last_error": stats.get("last_error"),
            "scrapes_per_hour_avg": round(stats.get("total_scrapes", 0) / max(1, (datetime.now(timezone.utc) - datetime.fromisoformat(stats.get("start_time"))).total_seconds() / 3600), 1) if stats.get("start_time") else 0
        },
        "system": {
            "memory_optimization": "deques_active",
            "ram_limit_mb": 1024
        }
    }
