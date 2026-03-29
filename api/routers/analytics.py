from fastapi import APIRouter
from typing import List, Dict
from services.analytics.microstructure import calculate_mpi

router = APIRouter(prefix="/api/v3/analytics")

@router.get("/regime")
async def get_market_regime(pair: str = "USDT-COP", exchange: str = "BINANCE"):
    """
    Exposición de Modelos Analíticos (v3.7).
    Retorna los componentes crudos del MPI para procesamiento en modelos externos de ML.
    """
    compound_pair = f"{exchange.upper()}_{pair}"
    data = calculate_mpi(compound_pair)
    if "error" in data:
        return {
            "regime": "ERROR",
            "description": f"Error calculando régimen: {data['error']}",
            "components": {},
            "status": "unavailable"
        }
    
    return {
        "regime": data.get("state"),
        "description": "Desglose de componentes de microestructura (MPI) para interoperabilidad con agentes externos.",
        "components": {
            "compression_sc": {
                "value": data.get("factors", {}).get("compression", 0),
                "description": "Compresión de Spread vs Promedio 30d (Normalizado 0-1)"
            },
            "refresh_rp": {
                "value": data.get("factors", {}).get("refresh", 0),
                "description": "Frecuencia de actualización de precios en Top 10 (Normalizado 0-1)"
            },
            "liquid_imbalance_li": {
                "value": data.get("factors", {}).get("imbalance", 0),
                "description": "Ratio de volumen entre Bid/Ask (Normalizado 0-1)"
            },
            "depth_resilience_vs": {
                "value": data.get("factors", {}).get("depth", 0),
                "description": "Resiliencia de profundidad ante órdenes de 10k USDT (Normalizado 0-1)"
            }
        },
        "final_mpi": data.get("mpi"),
        "timestamp": data.get("timestamp")
    }
