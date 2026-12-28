#!/usr/bin/env python3
import logging
import os
import threading
import time
from typing import Optional
from core.scheduler import start_scheduler
from core.app_config import CONFIG
from core import ram_window, aggregator

logger = logging.getLogger(__name__)


def get_internal_pulse_headers() -> dict:
    """Construye la cabecera X-API-Key para el pulso interno Worker -> API.

    Prioriza API_KEY (configurada en .env) y usa INTERNAL_API_KEY como fallback.
    """
    key = (
        os.getenv("API_KEY")
        or os.getenv("INTERNAL_API_KEY")
        or "fastmoney_dashboard_v3"
    ).strip()
    return {"X-API-Key": key}


def get_internal_pulse_url() -> str:
    """Retorna la URL local del endpoint interno de pulso respetando API_PORT."""
    port = (os.getenv("API_PORT") or "8000").strip()
    return f"http://127.0.0.1:{port}/api/v3/pulse/internal"


_ingest_thread: Optional[threading.Thread] = None
_ingest_stop_event: threading.Event = threading.Event()
_sched = None
_window = None


def _ingest_loop(window: ram_window.RamWindow, stop_event: threading.Event, interval: int = 60, min_rows: int = 100):
    """
    Loop de ingesta: obtiene anuncios por par y exchange y los añade a RAM.
    """
    from exchanges.factory import ExchangeFactory
    
    while not stop_event.wait(0):
        try:
            # Iterar sobre todos los exchanges activos integrados
            exchanges = ["binance", "bybit"]  
            for ex_name in exchanges:
                ex_instance = ExchangeFactory.get_exchange(ex_name)
                
                for pair in CONFIG.get('pares', []):
                    parts = pair.split('-', 1)
                    asset = parts[0] if len(parts) == 2 else "USDT"
                    fiat = parts[1] if len(parts) == 2 else pair
                    try:
                        buy_ads, sell_ads = ex_instance.get_ads(fiat=fiat, asset=asset, min_ads=min_rows)
                        
                        # Combinar y normalizar etiquetas
                        ads = []
                        for a in buy_ads:
                            a['side'] = 'buy' # asegurar normalización
                            ads.append(a)
                        for a in sell_ads:
                            a['side'] = 'sell'
                            ads.append(a)
                            
                        # Mapear el pair agregándole el exchange al principio para separar flujos de Bybit y Binance
                        compound_pair = f"{ex_name.upper()}_{pair}"
                        window.append_snapshot(compound_pair, ads, exchange=ex_name)
                    except Exception as e:
                        logger.error(f"Error ingestando {pair} desde {ex_name}: {e}")
                        window.report_error(pair, str(e))
                        
        except Exception as e:
            logger.exception("Error en ingest loop: %s", e)
            
        if stop_event.wait(interval):
            break


def start_worker(fetch_interval: int = 300, snapshot_interval: int = 600, ingest_interval: int = 60, ingest_min_rows: int = 100):
    """Start scheduler, RAM window, aggregator and ingest thread."""
    global _ingest_thread, _ingest_stop_event, _sched, _window
    
    # Asegurar tablas DB
    from core import db
    db.init_db()
    if _sched is not None:
        return
    _sched = start_scheduler(
        CONFIG,
        fetch_interval=fetch_interval,
        snapshot_interval=snapshot_interval,
        prune_interval_hours=24,
        prune_days=7,
    )
    _window = ram_window.init_global(window_seconds=6 * 3600)
    aggregator.start_aggregator(_window, bucket_seconds=600)

    # Inyectar callback para reportar a api_gram por http local
    def on_window_update_http(pair: str, snap):
        try:
            import requests, os
            from datetime import datetime, timezone
            from services.analytics.microstructure import calculate_mpi
            from statistics import mean, stdev
            
            mpi_data = calculate_mpi(pair)
            flow = _window.get_flow_rotation(pair) or {}
            
            # Extraer exchange y pair estandar
            try:
                ex_name, standard_pair = pair.split('_')
            except ValueError:
                ex_name, standard_pair = "BINANCE", pair

            # Calcular Muros de Liquidez (v3.2 Sync)
            walls = []
            buy_depth = []
            market_depth = []
            try:
                dq = _window.pair_index.get(pair)
                if dq:
                    snap = dq[-1]
                    # 1. Extraer profundidades para API v3.2 (Top 100)
                    # side='buy' (Sellers) -> User buys (Cost)
                    b_ads = sorted([a for a in snap.ads if a.side == 'buy'], key=lambda x: x.price)[:100]
                    # side='sell' (Buyers) -> User sells (Exit)
                    s_ads = sorted([a for a in snap.ads if a.side == 'sell'], key=lambda x: x.price, reverse=True)[:100]
                    
                    buy_depth = [{
                        "price": a.price,
                        "volume": a.quantity,
                        "merchant": a.merchant,
                        "id": a.ad_id
                    } for a in b_ads]
                    
                    market_depth = [{
                        "price": a.price,
                        "volume": a.quantity,
                        "merchant": a.merchant,
                        "id": a.ad_id
                    } for a in s_ads]

                    # 2. Calcular Muros
                    for side in ['buy', 'sell']:
                        v_list = [a.quantity for a in snap.ads if a.side == side]
                        if len(v_list) > 2:
                            m = mean(v_list)
                            s = stdev(v_list)
                            for ad in snap.ads:
                                if ad.side == side and ad.quantity > (m + 2.5 * s) and ad.quantity > 30000:
                                    walls.append({
                                        "side": side,
                                        "price": ad.price,
                                        "volume": ad.quantity,
                                        "merchant": ad.merchant[:8]
                                    })
            except Exception as e:
                logger.warning(f"Error calculando muros/profundidad en worker: {e}")

            # Obtener Top Merchants para el Dashboard (Fallback) vía pool WAL de core/db.py
            merchants = []
            try:
                import sqlite3
                conn = db.get_db_connection()
                conn.row_factory = sqlite3.Row
                cur = conn.cursor()
                try:
                    cur.execute(
                        "SELECT nickname, automation_score, classification FROM merchant_registry "
                        "ORDER BY last_seen DESC LIMIT 5"
                    )
                    merchants = [dict(r) for r in cur.fetchall()]
                finally:
                    cur.close()
                    conn.row_factory = None
            except Exception:
                pass

            summary = {
                "status": "pulse_ok",
                "type": "market_update",
                "pair": standard_pair,
                "exchange": ex_name,
                "mpi": {
                    "score": mpi_data.get('mpi', 0),
                    "state": mpi_data.get('state', 'N/D')
                },
                "flow": flow, # Enviamos el dict completo de RamWindow
                "volume_flow": { # Frontend Dashboard Legacy compat
                    "buy_pressure": round(flow.get('total_rotated', {}).get('buy', 0), 2),
                    "sell_pressure": round(flow.get('total_rotated', {}).get('sell', 0), 2),
                    "delta_surplus": round(flow.get('delta_surplus', 0), 2)
                },
                "buy_depth": buy_depth,
                "market_depth": market_depth,
                "walls": sorted(walls, key=lambda x: x['volume'], reverse=True)[:5],
                "merchants": merchants,
                "ts_utc": datetime.now(timezone.utc).isoformat(),
                "timestamp": datetime.now(timezone.utc).isoformat()
            }

            
            requests.post(
                get_internal_pulse_url(),
                json=summary,
                headers=get_internal_pulse_headers(),
                timeout=2,
            )
        except Exception as e:
            # Ignoramos si api_gram está desconectado
            pass

    _window.on_update_callbacks.append(on_window_update_http)

    _ingest_stop_event.clear()
    _ingest_thread = threading.Thread(target=_ingest_loop, args=(
        _window, _ingest_stop_event, ingest_interval, ingest_min_rows), daemon=False)
    _ingest_thread.start()


def stop_worker():
    """Stop ingest, aggregator, ram window and scheduler."""
    global _ingest_thread, _ingest_stop_event, _sched, _window
    try:
        if _ingest_stop_event is not None:
            _ingest_stop_event.set()
    except Exception as e:
        logger.warning("Error setting ingest stop event: %s", e)
    try:
        if _ingest_thread is not None:
            _ingest_thread.join(timeout=5)
    except Exception as e:
        logger.warning("Error joining ingest thread: %s", e)
    try:
        aggregator.stop_aggregator()
    except Exception as e:
        logger.warning("Error stopping aggregator: %s", e)
    try:
        ram_window.stop_global()
    except Exception as e:
        logger.warning("Error stopping ram_window: %s", e)
    try:
        if _sched is not None:
            _sched.shutdown()
    except Exception as e:
        logger.warning("Error shutting down scheduler: %s", e)
    _ingest_thread = None
    _sched = None
    _window = None


def main():
    # start worker components
    start_worker()

    try:
        # blocking loop
        while True:
            time.sleep(60)
    except (KeyboardInterrupt, SystemExit):
        stop_worker()


if __name__ == "__main__":
    main()
