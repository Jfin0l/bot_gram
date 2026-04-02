from fastapi import APIRouter, Query
from typing import List, Dict, Optional
from datetime import datetime, timezone

from core.ram_window import get_global
from services.analytics.spread import ordered_lists, spread_from_pair

router = APIRouter(prefix="/api/v3")

@router.get("/strategy")
async def get_strategy_pos(
    pair: str = "USDT-COP",
    exchange: str = "BINANCE",
    target_spread: float = Query(..., description="Target net spread %"),
    op_cost: float = Query(0.0, description="Operational cost %")
):
    """
    Simulación de Estrategia P2P (v3.2).
    Encuentra la posición óptima para alcanzar un spread neto objetivo y devuelve profundidad local.
    """
    rw = get_global()
    compound_pair = f"{exchange.upper()}_{pair}"
    
    snapshot = None
    with rw.lock:
        dq = rw.pair_index.get(compound_pair)
        if dq:
            snapshot = dq[-1]
            
    if not snapshot:
        # Fallback a caché del worker (Arquitectura distribuida/PM2 isolation)
        from api.routers.pulse import _LATEST_PULSE
        cached = _LATEST_PULSE.get(compound_pair, {})
        
        c_buy_depth = cached.get("buy_depth", [])
        c_market_depth = cached.get("market_depth", [])
        
        if not c_buy_depth or not c_market_depth:
            return {
                "status": "error", 
                "message": f"No hay datos en memoria ni en cache para {compound_pair}. El worker debe estar activo."
            }
        
        # Mapear cache a estructuras compatibles con ordered_lists (objetos con .price, .merchant, .ad_id)
        # Reutilizamos SimpleNamespace para emular la clase Ad
        from types import SimpleNamespace
        buys = [SimpleNamespace(price=a["price"], quantity=a.get("volume", 0), merchant=a["merchant"], ad_id=a["id"]) for a in c_buy_depth]
        sells = [SimpleNamespace(price=a["price"], quantity=a.get("volume", 0), merchant=a["merchant"], ad_id=a["id"]) for a in c_market_depth]
    else:
        buys, sells = ordered_lists(snapshot)

    max_pos = min(len(buys), len(sells))
    
    target_pos = None
    actual_gross = None
    
    # 1. Buscar la primera posición que cumpla el criterio neto
    for i in range(max_pos):
        gross = spread_from_pair(buys[i], sells[i])
        if gross is not None:
            net = gross - op_cost
            if net >= target_spread:
                target_pos = i + 1
                actual_gross = gross
                break
    
    if target_pos is None:
        return {
            "status": "not_found",
            "pair": pair,
            "exchange": exchange,
            "message": f"Umbral del {target_spread}% neto inalcanzable en los primeros {max_pos} anuncios analizados.",
            "max_positions_scanned": max_pos,
            "details": {
                "op_cost": op_cost,
                "required_gross": round(target_spread + op_cost, 4)
            }
        }
    
    # 2. Extraer bloque de 10 anuncios adyacentes (ventana centrada si es posible)
    # Ejemplo: Si target_pos es 10, queremos 5-15 o similar.
    # Usaremos una ventana de 10 elementos.
    start_idx = max(0, target_pos - 5)
    end_idx = min(max_pos, start_idx + 10)
    
    # Re-ajuste si chocamos con el final
    if end_idx == max_pos:
        start_idx = max(0, end_idx - 10)
    
    market_block = []
    for j in range(start_idx, end_idx):
        g_sp = spread_from_pair(buys[j], sells[j])
        market_block.append({
            "pos": j + 1,
            "is_target": (j + 1 == target_pos),
            "buy": {
                "price": buys[j].price,
                "merchant": buys[j].merchant,
                "id": buys[j].ad_id
            },
            "sell": {
                "price": sells[j].price,
                "merchant": sells[j].merchant,
                "id": sells[j].ad_id
            },
            "metrics": {
                "gross_spread": round(g_sp, 4) if g_sp is not None else 0,
                "net_spread": round(g_sp - op_cost, 4) if g_sp is not None else 0
            }
        })
        
    return {
        "status": "strategy_ok",
        "pair": pair,
        "exchange": exchange,
        "calculation": {
            "target_net": target_spread,
            "operational_cost": op_cost,
            "required_gross": round(target_spread + op_cost, 4)
        },
        "result": {
            "recommended_pos": target_pos,
            "actual_net_spread": round(actual_gross - op_cost, 4),
            "actual_gross_spread": round(actual_gross, 4)
        },
        "market_block": market_block,
        "ts_utc": datetime.now(timezone.utc).isoformat()
    }
