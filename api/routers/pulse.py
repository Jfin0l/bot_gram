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
    standard_pair = data.get("pair", "USDT-COP")
    exchange = data.get("exchange", "BINANCE")
    compound_pair = f"{exchange.upper()}_{standard_pair}"
    _LATEST_PULSE[compound_pair] = data
    
    # Broadcast inmediato a Dashboards conectados vía WebSocket
    await manager.broadcast(data, "market_summary")
    return {"status": "ok", "broadcasted": True}

@router.get("/pulse")
async def get_pulse(pair: str = "USDT-COP", exchange: str = "BINANCE", history: bool = Query(False)):
    """
    Consolidated Intelligence Endpoint (v3.2).
    MPI, Flow, Walls from RAM (<100ms) + Optional History from DB.
    """
    rw = get_global()
    compound_pair = f"{exchange.upper()}_{pair}"
    
    # 0. Base de datos caliente pushada por el worker
    cached = _LATEST_PULSE.get(compound_pair, {})

    # 1. MPI & Market State (Calculado o desde cache si fallara RAM)
    mpi_data = calculate_mpi(compound_pair)
    # Si el MPI calculado localmente es 0 (posible RAM vacía), intentamos usar el cache del worker
    if mpi_data.get('mpi', 0) == 0 and cached.get('mpi'):
        # Adaptar cache que viene como {score, state} al formato {mpi, state} si es necesario
        c_mpi = cached.get('mpi')
        mpi_data = {
            'mpi': c_mpi.get('score', 0),
            'state': c_mpi.get('state', 'N/D')
        }
    
    # 2. Real Flow Rotation
    flow = rw.get_flow_rotation(compound_pair) or {}
    # Priorizar cache si RAM local no tiene datos históricos de flujo (frecuente en arquitectura distribuida)
    if (not flow or not flow.get('total_rotated')) and cached.get('flow'):
        c_flow = cached.get('flow')
        # Si el cache ya viene con el formato final simplificado, lo adaptamos al esperado por el constructor de respuesta
        if 'rotated_buy' in c_flow and 'total_rotated' not in c_flow:
            flow = {
                'total_rotated': {
                    'buy': c_flow.get('rotated_buy', 0),
                    'sell': c_flow.get('rotated_sell', 0)
                },
                'delta_surplus': c_flow.get('delta_surplus', 0),
                'velocity_usdt_min': c_flow.get('velocity', {'buy':0, 'sell':0})
            }
        else:
            flow = c_flow
    
    # 3. Liquidity Walls (Anomalias en RAM)
    walls = []
    # Usar cache del worker por defecto
    if cached.get('walls'):
        walls = cached.get('walls')
    else:
        # Fallback a RAM local (solo si hay datos)
        with rw.lock:
            dq = rw.pair_index.get(compound_pair)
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

    # 4. Optional 24h Heatmap (Spread distribution)
    heatmap = []
    if history:
        try:
            conn = db.get_db_connection()
            cur = conn.cursor()
            cutoff = (datetime.now(timezone.utc) - timedelta(hours=24)).isoformat()
            # Agrupar por hora para el heatmap
            cur.execute(
                "SELECT strftime('%Y-%m-%dT%H:00:00', timestamp) as hr, AVG(spread_pct) "
                "FROM spread_analysis "
                "WHERE pair = ? AND timestamp > ? GROUP BY hr ORDER BY hr ASC",
                (compound_pair, cutoff)
            )
             # ... if table has changed or just fetch raw for frontend to grid.
            # Fallback spread list if heatmap grouping fails on older sqlite versions
            cur.execute(
                "SELECT timestamp, spread_pct FROM spread_analysis "
                "WHERE pair = ? AND timestamp > ? ORDER BY timestamp ASC",
                (compound_pair, cutoff)
            )
            rows = cur.fetchall()
            hist_spread = [{"ts": r[0], "spread": round(r[1], 4)} for r in rows]
        except Exception:
            pass

    # 5. Top Participants (v3.2)
    merchants = []
    try:
        conn = db.get_db_connection()
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        cur.execute(
            "SELECT nickname, automation_score, classification FROM merchant_registry "
            "ORDER BY last_seen DESC LIMIT 5"
        )
        merchants = [dict(r) for r in cur.fetchall()]
        # Reset row_factory to not affect other queries in the same thread
        conn.row_factory = None
    except Exception:
        pass
        
    # Fallback a cache si la DB falló o está vacía y tenemos datos en el cache del worker
    if not merchants and cached.get('merchants'):
        merchants = cached.get('merchants')

    # 6. Order Depth (v3.2 Consistente)
    buy_depth = []
    market_depth = [] # Sell Side (User Exit)
    
    # Intento 1: Extracción directa de RAM (Prioridad técnica si el proceso es compartido)
    with rw.lock:
        dq = rw.pair_index.get(compound_pair)
        if dq:
            snap = dq[-1]
            b_ads = sorted([a for a in snap.ads if a.side == 'buy'], key=lambda x: x.price)[:100]
            s_ads = sorted([a for a in snap.ads if a.side == 'sell'], key=lambda x: x.price, reverse=True)[:100]
            
            buy_depth = [{"price": a.price, "volume": a.quantity, "merchant": a.merchant, "id": a.ad_id} for a in b_ads]
            market_depth = [{"price": a.price, "volume": a.quantity, "merchant": a.merchant, "id": a.ad_id} for a in s_ads]

    # Intento 2: Fallback a cache del worker (Arquitectura distribuida/PM2)
    if not buy_depth and cached.get('buy_depth'):
        buy_depth = cached.get('buy_depth')
    if not market_depth and cached.get('market_depth'):
        market_depth = cached.get('market_depth')

    # Consolidated Minified JSON con Semántica para Agentes
    return {
        "status": "pulse_ok",
        "description": "Heartbeat consolidado de inteligencia P2P FastMoney.",
        "pair": pair,
        "mpi": {
            "score": mpi_data.get('mpi', 0),
            "state": mpi_data.get('state', 'N/D'),
            "label": "Market Pressure Index (0-100)"
        },
        "flow": {
            "rotated_buy": round(flow.get('total_rotated', {}).get('buy', 0), 2),
            "rotated_sell": round(flow.get('total_rotated', {}).get('sell', 0), 2),
            "delta_surplus": flow.get('delta_surplus', 0),
            "velocity": flow.get('velocity_usdt_min', {"buy": 0, "sell": 0}),
            "hint": "Rotated Buy represents USDT flow entering by consuming SELL ads."
        },
        "buy_depth": buy_depth,
        "market_depth": market_depth,
        "walls": sorted(walls, key=lambda x: x['volume'], reverse=True)[:5],
        "merchants": merchants,
        "history_24h": hist_spread if history else None,
        "ts_utc": datetime.now(timezone.utc).isoformat(),
        "context_hint": "Designed for MCP Agents and Finance LLMs."
    }

