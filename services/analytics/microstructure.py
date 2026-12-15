import logging
from typing import List, Optional
from datetime import datetime, timezone, timedelta
from statistics import mean, pstdev
from core.ram_window import get_global
from core import db, processor
from core.processor import ai_meta

logger = logging.getLogger(__name__)

def normalize(value: float, min_val: float, max_val: float) -> float:
    """Normaliza un valor entre 0.0 y 1.0."""
    if max_val <= min_val:
        return 0.0
    return max(0.0, min(1.0, (value - min_val) / (max_val - min_val)))

def calculate_mpi(pair: str = 'USDT-COP') -> dict:
    """
    Calcula el Market Pressure Index (MPI) basado en microestructura.
    Fórmula: MPI = (0.35 * Sc + 0.25 * Rp + 0.20 * Li + 0.20 * Vs) * 100
    """
    rw = get_global()
    if not rw:
        return {"mpi": 0, "state": "N/A", "error": "RAM no disponible"}

    with rw.lock:
        dq = rw.pair_index.get(pair)
        if not dq or not dq[-1].ads:
            return {"mpi": 0, "state": "N/A", "error": "Sin datos"}
        
        snap = dq[-1]
        buys = sorted([a for a in snap.ads if a.side == 'buy'], key=lambda x: x.price)
        sells = sorted([a for a in snap.ads if a.side == 'sell'], key=lambda x: x.price, reverse=True)

    # 1. Spread Compression (Sc) - Peso: 35%
    # Spread Actual vs Promedio 30d (o último disponible)
    try:
        current_spread = 0.0
        if buys and sells:
            current_spread = ((buys[0].price - sells[0].price) / sells[0].price) * 100
        
        # Obtenemos histórico de spread de los últimos 30 días
        history = db.fetch_metrics_history(pair, 'avg_spread_top50', since_hours=24 * 30)
        avg_spread_long = mean([m['value'] for m in history]) if history else current_spread
        
        # Sc = 1 - (Current / Avg). Si actual es menor, Sc aumenta.
        sc = 1.0 - (current_spread / avg_spread_long) if avg_spread_long > 0 else 0.5
        sc = max(0.0, min(1.0, sc))
    except Exception:
        sc = 0.5

    # 2. Refresh Intensity (Rp) - Peso: 25%
    # Cambios de precio en el Top 10 en los últimos 5 min
    try:
        # Consultamos la tabla ad_lifecycle para cambios recientes
        # Nota: Rp = Cambios / Umbral (20 por minuto -> 100 en 5 min)
        # Como es una métrica nueva, si no hay datos usamos un valor base
        conn = db.get_db_connection()
        cur = conn.cursor()
        try:
            cutoff = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
            cur.execute(
                "SELECT SUM(price_changes) FROM ad_lifecycle WHERE pair = ? AND last_seen >= ?",
                (pair, cutoff)
            )
            total_changes = cur.fetchone()[0] or 0
        finally:
            cur.close()
        
        rp = normalize(total_changes, 0, 50) # Umbral de 50 cambios en 5 min para el top
    except Exception:
        rp = 0.5

    # 3. Liquidity Imbalance (Li) - Peso: 20%
    try:
        vol_buy = sum(a.quantity for a in buys[:50])
        vol_sell = sum(a.quantity for a in sells[:50])
        total_vol = vol_buy + vol_sell
        if total_vol > 0:
            li = abs(vol_buy - vol_sell) / total_vol
        else:
            li = 0
    except Exception:
        li = 0.5

    # 4. Depth Resilience (Vs) - Peso: 20%
    # Slippage inverso. Si el slippage es bajo, Vs es alto.
    try:
        from services.analytics.depth import calculate_slippage
        # Evaluamos slippage para $10,000 en el lado de venta (o compra si falta)
        target_ads = sells if sells else buys
        avg_price, slip_buy = calculate_slippage(target_ads, 10000)
        if avg_price is None:
            # Liquidez insuficiente para absorber 10,000 USDT -> resiliencia nula
            vs = 0.0
        else:
            # Vs = 1 - Slippage (normalizado, asumiendo max 2% como muy bajo)
            vs = 1.0 - normalize(slip_buy, 0.0, 2.0)
    except Exception as exc:
        logger.warning(f"Error calculando Vs en calculate_mpi({pair}): {exc}")
        vs = 0.0

    # Cálculo Final
    weights = [0.35, 0.25, 0.20, 0.20]
    scores = [sc, rp, li, vs]
    final_score = sum(w * s for w, s in zip(weights, scores))
    
    # 5. Ghost Liquidity Factor (Penalty) - v4.2
    # Si detectamos spoofing_events en el ram window, penalizamos el score para alertar manipulación.
    flow_data = rw.get_flow_rotation(pair)
    is_spoofing = flow_data.get('spoofing_detected', False) if not isinstance(flow_data, dict) or "error" not in flow_data else False
    ghost_penalty = 15 if is_spoofing else 0 # Penalización de 15 puntos por manipulación detectada
    
    mpi = max(0, min(100, round(final_score * 100) - ghost_penalty))

    # Estado del Mercado
    if mpi < 30:
        state = "LENTO"
        desc = "Baja actividad competitiva. Spreads amplios y estables."
    elif mpi <= 70:
        state = "COMPETITIVO"
        desc = "Mercado en equilibrio dinámico. Participación regular."
    else:
        state = "GUERRA DE PRECIOS"
        desc = "Alta presión competitiva. Frecuentes cambios de precio y spreads estrechos."

    # Identificar el driver principal
    factors = [
        ("Spread Compression", sc),
        ("Refresh Intensity", rp),
        ("Liquidity Imbalance", li),
        ("Market Depth", vs)
    ]
    driver = max(factors, key=lambda x: x[1])[0]

    return {
        "pair": pair,
        "mpi": mpi,
        "state": state,
        "description": desc,
        "factors": {
            "compression": sc,
            "refresh": rp,
            "imbalance": li,
            "depth": vs
        },
        "manipulation": {
            "is_spoofing": is_spoofing,
            "penalty": ghost_penalty
        },
        "main_driver": driver,
        "timestamp": datetime.now(timezone.utc).isoformat()
    }

def calculate_edv(pair: str) -> dict:
    """
    Calcula la Velocidad de Profundidad Efectiva (EDV) v4.2.
    Segmenta el Order Book y encuentra el Optimal_Rank de competitividad.
    """
    rw = get_global()
    if not rw: return {}
    
    with rw.lock:
        dq = rw.pair_index.get(pair)
        if not dq or not dq[-1].ads: return {}
        snap = dq[-1]
        
        # Segmentar Ads (Solo Sell Ads para Compradores, o Buy Ads para Vendedores)
        # Aquí usamos Sell Ads (punta superior) como referencia de liquidez de entrada
        all_ads = sorted([a for a in snap.ads if a.side == 'sell'], key=lambda x: x.price)
        
    segments = {
        "A": all_ads[0:10],
        "B": all_ads[10:40],
        "C": all_ads[40:100]
    }
    
    res = {}
    for seg, ads in segments.items():
        if ads:
            vol = sum(a.quantity for a in ads)
            avg_p = mean([a.price for a in ads])
            res[seg] = {"volume": vol, "avg_price": avg_p, "count": len(ads)}
        else:
            res[seg] = {"volume": 0, "avg_price": 0, "count": 0}
            
    # Calcular Optimal_Rank: Puesto con mejor relación Spread/Volumen proyectado
    # Lógica: Aquel con mayor spread que mantenga una rotación saludable (>20%)
    flow = rw.get_flow_rotation(pair)
    optimal_rank = "1-10 (Rango A)"
    if not isinstance(flow, dict) or "error" in flow:
        return {"segments": res, "optimal_rank": optimal_rank}
        
    # Comparar ratios de rotación de bloques (v3.1) para decidir
    b1 = flow['ratio'].get('buy', 0) if isinstance(flow['ratio'], dict) else 0
    # Si bloque 1-10 está saturado (>80% rotación), el Optimal_Rank baja a B
    if b1 > 0.80: optimal_rank = "11-40 (Rango B)"
    
    return {"segments": res, "optimal_rank": optimal_rank}

def handle_market(args: List[str], pair: str = 'USDT-COP', user_id: str = None) -> str:
    """Implementación del comando /market."""
    data = calculate_mpi(pair)
    if "error" in data:
        return f"⚠️ Error: {data['error']}"

    # Mapeo de Estado Térmico
    if data['mpi'] < 30:
        thermal = "❄️ COLD (Mercado Lento/Estable)"
    elif data['mpi'] <= 75:
        thermal = "⚖️ NORMAL (Dinámico/Saludable)"
    else:
        thermal = "🔥 HOT (Guerra de Precios/Agresivo)"

    # EDV Data Extension (v4.2)
    edv = calculate_edv(pair)
    
    lines = [
        f"🧭 <b>ESTADO DE MICROESTRUCTURA</b> ({pair})",
        "",
        f"🌡️ <b>ESTADO TÉRMICO: {thermal}</b>",
        f"📊 <b>MPI Score: {data['mpi']} / 100</b>",
        f"📦 Fase: <b>{data['state']}</b>",
        f"<i>{data['description']}</i>",
        "",
        "<b>Componentes de Presión:</b>",
        f"• Compresión Spread: {data['factors']['compression']*100:>4.1f}%",
        f"• Intensidad Refresco: {data['factors']['refresh']*100:>4.1f}%",
        f"• Desequilibrio Liq: {data['factors']['imbalance']*100:>4.1f}%",
        f"• Resiliencia Dept: {data['factors']['depth']*100:>4.1f}%",
        "",
        f"🚀 <b>Driver Principal:</b> {data['main_driver']}",
        f"👻 <b>Ghost Liquidity:</b> {'⚠️ DETECTADA (-15pts)' if data['manipulation']['is_spoofing'] else '✅ ESTABLE'}",
        "",
        "📐 <b>Segmentación EDV (Effective Depth):</b>",
        f"• Rango A (1-10):  <b>{edv['segments'].get('A', {}).get('volume', 0):.0f} USDT</b>",
        f"• Rango B (11-40): <b>{edv['segments'].get('B', {}).get('volume', 0):.0f} USDT</b>",
        f"• Rango C (41-100):<b>{edv['segments'].get('C', {}).get('volume', 0):.0f} USDT</b>",
        f"🎯 <b>Optimal Rank:</b> {edv.get('optimal_rank', 'N/D')}",
        "",
        f"💡 <i>El MPI mide la agresividad competitiva mediante análisis de microestructura.</i>"
    ]
    
    return "\n".join(lines) + ai_meta(data, user_id)
