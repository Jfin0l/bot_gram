from fastapi import APIRouter, Header, HTTPException, WebSocket, WebSocketDisconnect
from typing import List, Optional
from datetime import datetime, timezone
import asyncio

from api.schemas.market import MarketSummary, VolumeProfile, VolumeBlock, TopBotsResponse, MerchantIntel
from api.websocket_manager import manager
from core.ram_window import get_global
from services.analytics.microstructure import calculate_mpi
from core import db

router = APIRouter(prefix="/api/v1")

@router.get("/market/summary", response_model=MarketSummary)
async def get_market_summary(pair: str = "USDT-COP", exchange: str = "BINANCE"):
    rw = get_global()
    compound_pair = f"{exchange.upper()}_{pair}"
    mpi_data = calculate_mpi(compound_pair)
    spread = (rw.get_live_spread(compound_pair) or 0)
    flow = rw.get_flow_rotation(compound_pair) or {}
    
    return MarketSummary(
        pair=pair,
        mpi=mpi_data.get('mpi', 0),
        state=mpi_data.get('state', 'N/D'),
        spread=round(spread, 2),
        flow_velocity_buy=flow.get('velocity', {}).get('buy', 0),
        flow_velocity_sell=flow.get('velocity', {}).get('sell', 0),
        timestamp=datetime.now(timezone.utc)
    )

@router.get("/market/depth", response_model=VolumeProfile)
async def get_market_depth(pair: str = "USDT-COP", exchange: str = "BINANCE"):
    rw = get_global()
    compound_pair = f"{exchange.upper()}_{pair}"
    flow = rw.get_flow_rotation(compound_pair) or {}
    if flow and "error" in flow:
        raise HTTPException(status_code=404, detail=flow["error"])
    elif not flow:
        flow = {'blocks': {'buy': {}, 'sell': {}}, 'ratio': {'buy': 0, 'sell': 0}}
        
    blocks = []
    # Generar bloques de distribución Price vs Volume
    # En este caso usamos los bloques por posición ya calculados en v3.1
    for b in range(1, 11):
        blocks.append(VolumeBlock(
            pos_range=f"{(b-1)*10+1}-{b*10}",
            buy_flow=flow['blocks']['buy'].get(b, 0),
            sell_flow=flow['blocks']['sell'].get(b, 0)
        ))
        
    return VolumeProfile(
        pair=pair,
        blocks=blocks,
        rotation_ratio_buy=flow['ratio'].get('buy', 0),
        rotation_ratio_sell=flow['ratio'].get('sell', 0),
        timestamp=datetime.now(timezone.utc)
    )

@router.get("/merchants/top-bots", response_model=TopBotsResponse)
async def get_top_bots():
    # Obtener bots identificados desde DB
    import sqlite3
    conn = sqlite3.connect(db.DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()
    cur.execute(
        "SELECT nickname, merchant_id, automation_score, classification, last_seen FROM merchant_registry "
        "WHERE automation_score > 60 ORDER BY automation_score DESC LIMIT 10"
    )
    rows = cur.fetchall()
    conn.close()
    
    participants = []
    for r in rows:
        participants.append(MerchantIntel(
            nickname=r['nickname'],
            id=r['merchant_id'],
            score=r['automation_score'],
            classification=r['classification'],
            fingerprint="0X_GENERATED", # Placeholder as we don't store it yet in registry
            last_seen=datetime.fromisoformat(r['last_seen'])
        ))
        
    return TopBotsResponse(
        last_update=datetime.now(timezone.utc),
        participants=participants
    )

@router.websocket("/ws/market-stream")
async def websocket_endpoint(websocket: WebSocket, channel: str = "market_summary"):
    await manager.connect(websocket, channel)
    try:
        while True:
            # Mantener conexión viva
            data = await websocket.receive_text()
            # Podríamos manejar suscripciones dinámicas aquí
    except WebSocketDisconnect:
        manager.disconnect(websocket, channel)

from fastapi import Request
@router.get("/ws/market-stream")
async def ws_fallback(request: Request):
    return {"headers": dict(request.headers), "client": str(request.client)}

# Inicialización de Callback para Broadcast Real-time
def setup_api_callbacks():
    rw = get_global()
    
    def on_window_update(pair: str, snap):
        # pair might be compound_pair here e.g. BINANCE_USDT-COP
        standard_pair = pair
        exchange = "BINANCE"
        if "_" in pair:
            exchange, standard_pair = pair.split("_", 1)
        # Este bridge se ejecuta en el hilo de ingestión
        # Generar resumen rápido para broadcast (v3.1 Dashboard ready)
        mpi_data = calculate_mpi(pair)
        flow = rw.get_flow_rotation(pair) or {}
        
        summary = {
            "type": "market_update",
            "pair": standard_pair,
            "exchange": exchange,
            "mpi": mpi_data.get('mpi', 0),
            "state": mpi_data.get('state'),
            "volume_flow": {
                "buy_pressure": round(flow.get('total_rotated', {}).get('buy', 0), 2),
                "sell_pressure": round(flow.get('total_rotated', {}).get('sell', 0), 2),
                "delta_surplus": round(flow.get('delta_surplus', 0), 2)
            },
            "timestamp": datetime.now(timezone.utc).isoformat()
        }
        
        # Debemos usar el loop de asyncio de la API si está corriendo
        try:
            loop = asyncio.get_event_loop()
            if loop.is_running():
                asyncio.run_coroutine_threadsafe(
                    manager.broadcast(summary, "market_summary"), 
                    loop
                )
        except Exception:
            pass

    rw.on_update_callbacks.append(on_window_update)
