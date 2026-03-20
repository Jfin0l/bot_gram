from fastapi import APIRouter, Header, HTTPException, Query, Request
from typing import List, Dict, Optional
from datetime import datetime, timezone, timedelta
import sqlite3
import json

from core.ram_window import get_global
from services.analytics.microstructure import calculate_mpi
from api.websocket_manager import manager
from core import db

router = APIRouter(prefix="/api/v3")

_LATEST_PULSE = {}

@router.post("/pulse/internal")
async def update_internal_pulse(request: Request):
    """Endpoint interno usado por bot_gram para pushear el estado real-time en memoria."""
    data = await request.json()
    pair = data.get("pair", "USDT-COP")
    _LATEST_PULSE[pair] = data
    
    # Broadcast inmediato a Dashboards conectados vía WebSocket
    await manager.broadcast(data, "market_summary")
    return {"status": "ok", "broadcasted": True}

@router.get("/pulse")
async def get_pulse(pair: str = "USDT-COP", history: bool = Query(False)):
    """
    Consolidated Intelligence Endpoint (v3.2).
    MPI, Flow, Walls from RAM (<100ms) + Optional History from DB.
    """
    rw = get_global()
    
    # Priorizar datos en caliente enviados desde el worker bot_gram
    cached = _LATEST_PULSE.get(pair)
    if cached and not history:
        # Re-formatear al formato pulse si es necesario, o devolver raw
        # Para compatibilidad con el dashboard `MarketGauge` y `VolumeFlow` usamos el JSON del worker:
        return cached

    # 1. MPI & Market State
    mpi_data = calculate_mpi(pair)
    
    # 2. Real Flow Rotation
    flow = rw.get_flow_rotation(pair) or {}
    
    # 3. Liquidity Walls (Anomalias en RAM)
    # Buscamos anuncios con volumen > 3 STDEV o > 50k que actúen como muro
    walls = []
    with rw.lock:
        dq = rw.pair_index.get(pair)
        if dq:
            snap = dq[-1]
            try:
                from statistics import mean, stdev
                for side in ['buy', 'sell']:
                    v_list = [a.quantity for a in snap.ads if a.side == side]
                    if len(v_list) > 2:
                        m = mean(v_list)
                        s = stdev(v_list)
                        for ad in snap.ads:
                            if ad.side == side and ad.quantity > (m + 2.5 * s):
                                walls.append({
                                    "side": side,
                                    "price": ad.price,
                                    "volume": ad.quantity,
                                    "merchant": ad.merchant[:8]
                                })
            except Exception:
                pass

    # 4. Optional 24h Spread History
    hist_spread = []
    if history:
        try:
            conn = sqlite3.connect(db.DB_PATH)
            cur = conn.cursor()
            cutoff = (datetime.now(timezone.utc) - timedelta(hours=24)).isoformat()
            cur.execute(
                "SELECT timestamp, spread_pct FROM spread_analysis "
                "WHERE pair = ? AND timestamp > ? ORDER BY timestamp ASC",
                (pair, cutoff)
            )
            rows = cur.fetchall()
            hist_spread = [{"ts": r[0], "spread": round(r[1], 4)} for r in rows]
            conn.close()
        except Exception:
            pass

    # Consolidated Minified JSON
    return {
        "status": "pulse_ok",
        "pair": pair,
        "mpi": {
            "score": mpi_data.get('mpi', 0),
            "state": mpi_data.get('state', 'N/D')
        },
        "flow": {
            "rotated_buy": round(flow.get('total_rotated', {}).get('buy', 0), 2),
            "rotated_sell": round(flow.get('total_rotated', {}).get('sell', 0), 2)
        },
        "walls": sorted(walls, key=lambda x: x['volume'], reverse=True)[:5],
        "history_24h": hist_spread if history else None,
        "ts_utc": datetime.now(timezone.utc).isoformat()
    }
