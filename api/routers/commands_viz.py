from __future__ import annotations

from datetime import datetime, timedelta, timezone
from statistics import mean, stdev
import time
from typing import Any, Dict, List, Optional, Tuple

from fastapi import APIRouter, HTTPException, Query

from core import db
from core.app_config import get_exchange_fee_config
from core.ram_window import get_global

router = APIRouter(prefix="/api/v3")

REALTIME_TTL_SECONDS = 60.0
HISTORICAL_TTL_SECONDS = 300.0
MAX_CACHE_ENTRIES = 256
UTC_MINUS_5 = timezone(timedelta(hours=-5))
DAY_NAMES_ES = ["Lun", "Mar", "Mié", "Jue", "Vie", "Sáb", "Dom"]

# Caché ligero en RAM con TTL: key -> {"expires_at": float, "payload": dict}
_VIZ_CACHE: Dict[Tuple[Any, ...], Dict[str, Any]] = {}


def clear_viz_cache() -> None:
    """Limpia la caché TTL de visualizaciones (útil para tests)."""
    _VIZ_CACHE.clear()


def _cache_get(key: Tuple[Any, ...]) -> Optional[Dict[str, Any]]:
    now = time.monotonic()
    entry = _VIZ_CACHE.get(key)
    if entry is None:
        return None
    if now >= entry["expires_at"]:
        _VIZ_CACHE.pop(key, None)
        return None
    return entry["payload"]


def _cache_set(key: Tuple[Any, ...], payload: Dict[str, Any], ttl_seconds: float) -> None:
    now = time.monotonic()
    if len(_VIZ_CACHE) >= MAX_CACHE_ENTRIES:
        expired = [k for k, v in _VIZ_CACHE.items() if now >= v["expires_at"]]
        for k in expired:
            _VIZ_CACHE.pop(k, None)
        if len(_VIZ_CACHE) >= MAX_CACHE_ENTRIES:
            oldest_key = next(iter(_VIZ_CACHE))
            _VIZ_CACHE.pop(oldest_key, None)
    _VIZ_CACHE[key] = {"expires_at": now + ttl_seconds, "payload": payload}


def _parse_iso_utc(raw: str) -> Optional[datetime]:
    if not raw:
        return None
    try:
        dt = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except Exception:
        return None


def _get_live_orderbook(compound_pair: str) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Obtiene listas ordenadas de compra/venta y muros desde RamWindow o caché _LATEST_PULSE."""
    rw = get_global()
    buys: List[Dict[str, Any]] = []
    sells: List[Dict[str, Any]] = []
    cached_walls: List[Dict[str, Any]] = []

    if rw is not None:
        with rw.lock:
            dq = rw.pair_index.get(compound_pair)
            if dq:
                snap = dq[-1]
                b_ads = sorted([a for a in snap.ads if a.side == "buy"], key=lambda x: x.price)[:40]
                s_ads = sorted([a for a in snap.ads if a.side == "sell"], key=lambda x: x.price, reverse=True)[:40]
                buys = [
                    {"price": float(a.price), "volume": float(a.quantity), "merchant": a.merchant}
                    for a in b_ads
                ]
                sells = [
                    {"price": float(a.price), "volume": float(a.quantity), "merchant": a.merchant}
                    for a in s_ads
                ]

    if not buys or not sells:
        from api.routers.pulse import _LATEST_PULSE

        cached = _LATEST_PULSE.get(compound_pair, {})
        if not buys and cached.get("buy_depth"):
            buys = [
                {
                    "price": float(a.get("price", 0)),
                    "volume": float(a.get("volume", 0)),
                    "merchant": str(a.get("merchant", "N/A")),
                }
                for a in cached.get("buy_depth", [])[:40]
            ]
        if not sells and cached.get("market_depth"):
            sells = [
                {
                    "price": float(a.get("price", 0)),
                    "volume": float(a.get("volume", 0)),
                    "merchant": str(a.get("merchant", "N/A")),
                }
                for a in cached.get("market_depth", [])[:40]
            ]
        cached_walls = list(cached.get("walls") or [])

    return buys, sells, cached_walls


def _build_spread_viz(pair: str, exchange: str, period: str, op_cost: Optional[float]) -> Dict[str, Any]:
    ex = exchange.upper()
    std_pair = pair.upper()
    compound_pair = f"{ex}_{std_pair}"
    hours_back = 24 if period == "24h" else 168

    fee_cfg = get_exchange_fee_config(ex)
    effective_fee = float(op_cost) if (op_cost is not None and op_cost >= 0) else float(fee_cfg["roundtrip_pct"])

    now_utc = datetime.now(timezone.utc)
    cutoff = (now_utc - timedelta(hours=hours_back)).isoformat()

    conn = db.get_db_connection()
    cur = conn.cursor()
    rows: List[Tuple[str, float]] = []
    try:
        cur.execute(
            "SELECT timestamp, spread_pct FROM spread_analysis "
            "WHERE pair = ? AND timestamp >= ? AND spread_pct IS NOT NULL "
            "ORDER BY timestamp ASC",
            (compound_pair, cutoff),
        )
        rows = cur.fetchall()

        if not rows:
            cur.execute(
                "SELECT timestamp_utc, spread_pct FROM snapshots "
                "WHERE pair = ? AND timestamp_utc >= ? AND spread_pct IS NOT NULL "
                "ORDER BY timestamp_utc ASC",
                (compound_pair, cutoff),
            )
            rows = cur.fetchall()
    except Exception:
        rows = []
    finally:
        cur.close()

    # Agrupar por fecha local (UTC-5) y hora (0..23)
    buckets: Dict[Tuple[str, int], List[float]] = {}
    all_gross: List[float] = []
    for ts_raw, sp in rows:
        dt = _parse_iso_utc(ts_raw)
        if dt is None or sp is None:
            continue
        local_dt = dt.astimezone(UTC_MINUS_5)
        date_str = local_dt.strftime("%Y-%m-%d")
        val = float(sp)
        buckets.setdefault((date_str, local_dt.hour), []).append(val)
        all_gross.append(val)

    now_local = now_utc.astimezone(UTC_MINUS_5)
    num_days = 2 if period == "24h" else 7
    date_objs = [(now_local - timedelta(days=offset)).date() for offset in range(num_days - 1, -1, -1)]

    matrix: List[Dict[str, Any]] = []
    best_window: Optional[Dict[str, Any]] = None

    for d_obj in date_objs:
        date_str = d_obj.isoformat()
        day_label = f"{DAY_NAMES_ES[d_obj.weekday()]} {d_obj.strftime('%d/%m')}"
        hours_list: List[Dict[str, Any]] = []
        for hr in range(24):
            vals = buckets.get((date_str, hr), [])
            if vals:
                avg_gross = round(mean(vals), 4)
                avg_net = round(avg_gross - effective_fee, 4)
                cell = {
                    "hour": hr,
                    "gross_spread": avg_gross,
                    "net_spread": avg_net,
                    "samples": len(vals),
                }
                if best_window is None or avg_net > best_window["net_spread"]:
                    best_window = {
                        "date": date_str,
                        "day_label": day_label,
                        "hour": hr,
                        "gross_spread": avg_gross,
                        "net_spread": avg_net,
                        "samples": len(vals),
                    }
            else:
                cell = {
                    "hour": hr,
                    "gross_spread": None,
                    "net_spread": None,
                    "samples": 0,
                }
            hours_list.append(cell)
        matrix.append({
            "date": date_str,
            "day_label": day_label,
            "hours": hours_list,
        })

    avg_gross_total = round(mean(all_gross), 4) if all_gross else 0.0
    avg_net_total = round(avg_gross_total - effective_fee, 4) if all_gross else 0.0

    return {
        "command": "spread",
        "pair": std_pair,
        "exchange": ex,
        "period": period,
        "timezone": "UTC-5",
        "has_data": len(all_gross) > 0,
        "matrix": matrix,
        "best_window": best_window,
        "summary": {
            "fee_pct": round(effective_fee, 4),
            "avg_gross_spread": avg_gross_total,
            "avg_net_spread": avg_net_total,
            "max_net_spread": round(max(all_gross) - effective_fee, 4) if all_gross else 0.0,
            "min_net_spread": round(min(all_gross) - effective_fee, 4) if all_gross else 0.0,
            "total_samples": len(all_gross),
        },
        "ts_utc": now_utc.isoformat(),
    }


def _build_depth_viz(pair: str, exchange: str) -> Dict[str, Any]:
    ex = exchange.upper()
    std_pair = pair.upper()
    compound_pair = f"{ex}_{std_pair}"
    buys, sells, cached_walls = _get_live_orderbook(compound_pair)

    def _detect_side_walls(ads: List[Dict[str, Any]], side: str) -> set:
        if len(ads) < 3:
            return set()
        vols = [a["volume"] for a in ads]
        m = mean(vols)
        s = stdev(vols) if len(vols) > 1 else 0.0
        threshold = max(m + 2.0 * s, m * 2.5)
        wall_indices = set()
        for idx, ad in enumerate(ads):
            if ad["volume"] >= threshold and ad["volume"] > 0:
                wall_indices.add(idx)
        return wall_indices

    buy_wall_idx = _detect_side_walls(buys, "buy")
    sell_wall_idx = _detect_side_walls(sells, "sell")

    walls: List[Dict[str, Any]] = []
    buy_curve: List[Dict[str, Any]] = []
    cum = 0.0
    for idx, ad in enumerate(buys):
        cum += ad["volume"]
        is_wall = idx in buy_wall_idx
        if is_wall:
            walls.append({"side": "buy", "pos": idx + 1, "price": ad["price"], "volume": round(ad["volume"], 2), "merchant": ad["merchant"]})
        buy_curve.append({
            "pos": idx + 1,
            "price": ad["price"],
            "volume": round(ad["volume"], 2),
            "cum_volume": round(cum, 2),
            "merchant": ad["merchant"],
            "is_wall": is_wall,
        })

    sell_curve: List[Dict[str, Any]] = []
    cum = 0.0
    for idx, ad in enumerate(sells):
        cum += ad["volume"]
        is_wall = idx in sell_wall_idx
        if is_wall:
            walls.append({"side": "sell", "pos": idx + 1, "price": ad["price"], "volume": round(ad["volume"], 2), "merchant": ad["merchant"]})
        sell_curve.append({
            "pos": idx + 1,
            "price": ad["price"],
            "volume": round(ad["volume"], 2),
            "cum_volume": round(cum, 2),
            "merchant": ad["merchant"],
            "is_wall": is_wall,
        })

    if not walls and cached_walls:
        walls = cached_walls[:8]

    best_buy = buys[0]["price"] if buys else None
    best_sell = sells[0]["price"] if sells else None
    mid_price = round((best_buy + best_sell) / 2.0, 4) if (best_buy and best_sell) else None
    top_spread_pct = round(((best_buy - best_sell) / best_sell) * 100.0, 4) if (best_buy and best_sell) else None

    return {
        "command": "depth",
        "pair": std_pair,
        "exchange": ex,
        "has_data": bool(buy_curve or sell_curve),
        "buy_curve": buy_curve,
        "sell_curve": sell_curve,
        "walls": sorted(walls, key=lambda w: w.get("volume", 0), reverse=True)[:8],
        "summary": {
            "best_buy": best_buy,
            "best_sell": best_sell,
            "mid_price": mid_price,
            "top_spread_pct": top_spread_pct,
            "total_buy_volume": round(buy_curve[-1]["cum_volume"], 2) if buy_curve else 0.0,
            "total_sell_volume": round(sell_curve[-1]["cum_volume"], 2) if sell_curve else 0.0,
            "wall_count": len(walls),
        },
        "ts_utc": datetime.now(timezone.utc).isoformat(),
    }


def _build_flow_viz(pair: str, exchange: str, window: str) -> Dict[str, Any]:
    ex = exchange.upper()
    std_pair = pair.upper()
    compound_pair = f"{ex}_{std_pair}"
    minutes = 60 if window == "1h" else 180
    bucket_mins = 5 if minutes == 60 else 15
    num_buckets = minutes // bucket_mins

    now_utc = datetime.now(timezone.utc)
    start_utc = now_utc - timedelta(minutes=minutes)

    # Inicializar buckets vacíos ordenados cronológicamente
    buckets: List[Dict[str, Any]] = []
    for i in range(num_buckets):
        b_start = start_utc + timedelta(minutes=i * bucket_mins)
        b_local = b_start.astimezone(UTC_MINUS_5)
        buckets.append({
            "bucket": b_local.strftime("%H:%M"),
            "buy_volume": 0.0,
            "sell_volume": 0.0,
            "net_delta": 0.0,
        })

    rw = get_global()
    has_events = False
    if rw is not None:
        with rw.lock:
            history = list(rw.flow_history.get(compound_pair) or [])
        for ts, side, _pos_block, delta in history:
            if ts is None:
                continue
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            if ts < start_utc:
                continue
            offset_min = (ts - start_utc).total_seconds() / 60.0
            idx = min(num_buckets - 1, max(0, int(offset_min // bucket_mins)))
            vol = abs(float(delta))
            # En RamWindow: consumo de anuncios 'sell' = demanda compradora (buy_volume)
            if side == "sell":
                buckets[idx]["buy_volume"] += vol
            else:
                buckets[idx]["sell_volume"] += vol
            has_events = True

    # Fallback a caché distribuida _LATEST_PULSE si el API corre separado del worker
    if not has_events:
        from api.routers.pulse import _LATEST_PULSE

        cached = _LATEST_PULSE.get(compound_pair, {})
        c_flow = cached.get("flow") or {}
        rot_buy = float(c_flow.get("rotated_buy", c_flow.get("total_rotated", {}).get("buy", 0)) or 0)
        rot_sell = float(c_flow.get("rotated_sell", c_flow.get("total_rotated", {}).get("sell", 0)) or 0)
        if rot_buy > 0 or rot_sell > 0:
            buckets[-1]["buy_volume"] = rot_buy
            buckets[-1]["sell_volume"] = rot_sell
            has_events = True

    total_buy = 0.0
    total_sell = 0.0
    for b in buckets:
        b["buy_volume"] = round(b["buy_volume"], 2)
        b["sell_volume"] = round(b["sell_volume"], 2)
        b["net_delta"] = round(b["buy_volume"] - b["sell_volume"], 2)
        total_buy += b["buy_volume"]
        total_sell += b["sell_volume"]

    net_delta = round(total_buy - total_sell, 2)
    dominant = "BUY" if net_delta > 0 else ("SELL" if net_delta < 0 else "NEUTRAL")

    return {
        "command": "flow",
        "pair": std_pair,
        "exchange": ex,
        "window": window,
        "timezone": "UTC-5",
        "has_data": has_events,
        "series": buckets,
        "summary": {
            "total_buy": round(total_buy, 2),
            "total_sell": round(total_sell, 2),
            "net_delta": net_delta,
            "dominant_side": dominant,
            "bucket_minutes": bucket_mins,
        },
        "ts_utc": now_utc.isoformat(),
    }


def _build_arbitraje_viz(
    fiat: str,
    capital: float,
    op_cost: Optional[float],
    network_fee_usdt: float = 0.30,
    asset: str = "USDT",
) -> Dict[str, Any]:
    fiat_code = fiat.upper()
    asset_code = (asset or "USDT").upper()
    std_pair = f"{asset_code}-{fiat_code}"
    net_fee_usdt = max(0.0, float(network_fee_usdt))

    exchanges_data: Dict[str, Dict[str, Any]] = {}
    for ex in ("BINANCE", "BYBIT"):
        compound_pair = f"{ex}_{std_pair}"
        buys, sells, _ = _get_live_orderbook(compound_pair)
        fees = get_exchange_fee_config(ex)
        fee_pct = float(op_cost) if (op_cost is not None and op_cost >= 0) else float(fees["roundtrip_pct"])

        if buys and sells:
            # Promedio top 3 para evitar ruido de un único anuncio atípico
            buy_price = round(mean([a["price"] for a in buys[:3]]), 4)
            sell_price = round(mean([a["price"] for a in sells[:3]]), 4)
            gross_pct = round(((buy_price - sell_price) / sell_price) * 100.0, 4) if sell_price else 0.0
            net_pct = round(gross_pct - fee_pct, 4)
            profit_fiat = round(capital * (net_pct / 100.0), 2)
            exchanges_data[ex] = {
                "exchange": ex,
                "has_data": True,
                "buy_price": buy_price,
                "sell_price": sell_price,
                "gross_spread_pct": gross_pct,
                "fee_pct": round(fee_pct, 4),
                "net_spread_pct": net_pct,
                "profit_fiat": profit_fiat,
            }
        else:
            exchanges_data[ex] = {
                "exchange": ex,
                "has_data": False,
                "buy_price": None,
                "sell_price": None,
                "gross_spread_pct": None,
                "fee_pct": round(fee_pct, 4),
                "net_spread_pct": None,
                "profit_fiat": None,
            }

    def _compute_cross_route(route_name: str, entry_price: float, exit_price: float, fee_pct: float) -> Dict[str, Any]:
        gross_pct = round(((exit_price - entry_price) / entry_price) * 100.0, 4) if entry_price else 0.0
        net_pct_before_network = round(gross_pct - fee_pct, 4)
        network_fee_fiat = round(net_fee_usdt * entry_price, 2)
        gross_profit_fiat = capital * (net_pct_before_network / 100.0)
        profit_fiat = round(gross_profit_fiat - network_fee_fiat, 2)
        effective_net_pct = round((profit_fiat / capital) * 100.0, 4) if capital > 0 else 0.0

        if net_pct_before_network > 0:
            break_even_capital_fiat = (
                round(network_fee_fiat / (net_pct_before_network / 100.0), 2)
                if network_fee_fiat > 0
                else 0.0
            )
        else:
            break_even_capital_fiat = None

        return {
            "route": route_name,
            "gross_pct": gross_pct,
            "fee_pct": round(fee_pct, 4),
            "net_pct_before_network": net_pct_before_network,
            "network_fee_usdt": round(net_fee_usdt, 4),
            "network_fee_fiat": network_fee_fiat,
            "net_pct": effective_net_pct,
            "profit_fiat": profit_fiat,
            "break_even_capital_fiat": break_even_capital_fiat,
            "is_above_break_even": bool(
                break_even_capital_fiat is not None and capital > break_even_capital_fiat and profit_fiat > 0
            ),
        }

    # Rutas cross-exchange (comprar cripto barato en A, transferir on-chain y vender caro en B)
    cross_routes: List[Dict[str, Any]] = []
    b_data = exchanges_data["BINANCE"]
    y_data = exchanges_data["BYBIT"]
    if b_data["has_data"] and y_data["has_data"]:
        b_fees = get_exchange_fee_config("BINANCE")
        y_fees = get_exchange_fee_config("BYBIT")
        cross_fee_pct = round(b_fees["maker_pct"] + y_fees["maker_pct"], 4)

        cross_routes.append(
            _compute_cross_route("BINANCE -> BYBIT", b_data["sell_price"], y_data["buy_price"], cross_fee_pct)
        )
        cross_routes.append(
            _compute_cross_route("BYBIT -> BINANCE", y_data["sell_price"], b_data["buy_price"], cross_fee_pct)
        )

    # Seleccionar la mejor opción neta disponible por ganancia real en moneda local
    candidates: List[Dict[str, Any]] = []
    for ex_name, ex_info in exchanges_data.items():
        if ex_info["has_data"]:
            candidates.append({
                "label": f"Ciclo local en {ex_name}",
                "net_pct": ex_info["net_spread_pct"],
                "profit_fiat": ex_info["profit_fiat"],
            })
    for route in cross_routes:
        candidates.append({
            "label": f"Cross {route['route']}",
            "net_pct": route["net_pct"],
            "profit_fiat": route["profit_fiat"],
        })

    best_option = max(candidates, key=lambda c: c["profit_fiat"]) if candidates else None
    valid_break_evens = [r["break_even_capital_fiat"] for r in cross_routes if r["break_even_capital_fiat"] is not None]
    min_break_even = min(valid_break_evens) if valid_break_evens else None

    return {
        "command": "arbitraje",
        "asset": asset_code,
        "fiat": fiat_code,
        "pair": std_pair,
        "capital": round(float(capital), 2),
        "network_fee_usdt": round(net_fee_usdt, 4),
        "min_break_even_capital_fiat": min_break_even,
        "has_data": any(v["has_data"] for v in exchanges_data.values()),
        "exchanges": exchanges_data,
        "cross_routes": cross_routes,
        "best_option": best_option,
        "ts_utc": datetime.now(timezone.utc).isoformat(),
    }


@router.get("/viz")
async def get_command_visualization(
    command: str = Query(..., description="Modo de visualización: spread | depth | flow | arbitraje"),
    pair: str = Query("USDT-COP", description="Par estándar (ej. USDT-COP, USDT-PEN, USDC-COP)"),
    exchange: str = Query("BINANCE", description="Exchange: BINANCE | BYBIT"),
    period: str = Query("7d", description="Periodo para spread: 24h | 7d"),
    window: str = Query("1h", description="Ventana para flow: 1h | 3h"),
    fiat: Optional[str] = Query(None, description="Moneda fiat para arbitraje (COP, VES, ARS, CLP, PEN, MXN)"),
    capital: float = Query(1000000.0, gt=0, description="Capital en moneda local para arbitraje"),
    op_cost: Optional[float] = Query(None, ge=0, description="Costo operativo opcional (%)"),
    network_fee_usdt: float = Query(0.30, ge=0.0, description="Costo fijo de retiro on-chain en USDT (default 0.30)"),
):
    """
    Endpoint unificado de visualización de comandos con caché TTL en RAM:
    - 60s para tiempo real (depth, flow, arbitraje)
    - 300s para históricos (spread)
    """
    cmd = (command or "").strip().lower()
    if cmd not in ("spread", "depth", "flow", "arbitraje"):
        raise HTTPException(
            status_code=400,
            detail="Comando inválido. Valores permitidos: spread, depth, flow, arbitraje",
        )

    norm_pair = pair.strip().upper()
    pair_parts = norm_pair.split("-", 1)
    norm_asset = pair_parts[0] if len(pair_parts) == 2 else "USDT"
    norm_ex = exchange.strip().upper()
    norm_period = "24h" if period.strip().lower() == "24h" else "7d"
    norm_window = "3h" if window.strip().lower() == "3h" else "1h"
    norm_fiat = (fiat.strip().upper() if fiat else (pair_parts[1] if len(pair_parts) == 2 else "COP"))
    norm_cost = round(float(op_cost), 4) if op_cost is not None else None
    norm_capital = round(float(capital), 2)
    norm_net_fee = round(float(network_fee_usdt), 4)

    ttl = HISTORICAL_TTL_SECONDS if cmd == "spread" else REALTIME_TTL_SECONDS
    cache_key = (cmd, norm_pair, norm_ex, norm_period, norm_window, norm_fiat, norm_capital, norm_cost, norm_net_fee)

    cached_payload = _cache_get(cache_key)
    if cached_payload is not None:
        return {
            **cached_payload,
            "cache": {"hit": True, "ttl_seconds": int(ttl)},
        }

    if cmd == "spread":
        payload = _build_spread_viz(norm_pair, norm_ex, norm_period, norm_cost)
    elif cmd == "depth":
        payload = _build_depth_viz(norm_pair, norm_ex)
    elif cmd == "flow":
        payload = _build_flow_viz(norm_pair, norm_ex, norm_window)
    else:
        payload = _build_arbitraje_viz(norm_fiat, norm_capital, norm_cost, norm_net_fee, asset=norm_asset)

    _cache_set(cache_key, payload, ttl)
    return {
        **payload,
        "cache": {"hit": False, "ttl_seconds": int(ttl)},
    }
