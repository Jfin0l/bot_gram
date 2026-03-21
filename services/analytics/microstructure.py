import logging
from typing import List, Optional
from datetime import datetime, timezone, timedelta
from statistics import mean, pstdev
from core.ram_window import get_global
from core import db, processor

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
        conn = db.sqlite3.connect(db.DB_PATH)
        cur = conn.cursor()
        cutoff = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
        cur.execute(
            "SELECT SUM(price_changes) FROM ad_lifecycle WHERE pair = ? AND last_seen >= ?",
            (pair, cutoff)
        )
        total_changes = cur.fetchone()[0] or 0
        conn.close()
        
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
        # Importamos localmente para evitar circulares
        from services.analytics.depth import calculate_slippage
        # Calculamos slippage para $10,000 en el lado de compra (SELL ads)
        _, slip_buy = calculate_slippage(sells, 10000)
        # Vs = 1 - Slippage (normalizado, asumiendo max 2% como muy bajo)
        vs = 1.0 - normalize(slip_buy, 0, 2.0)
    except Exception:
        vs = 0.5

    # Cálculo Final
    weights = [0.35, 0.25, 0.20, 0.20]
    scores = [sc, rp, li, vs]
    final_score = sum(w * s for w, s in zip(weights, scores))
    mpi = round(final_score * 100)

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
        "main_driver": driver,
        "timestamp": datetime.now(timezone.utc).isoformat()
    }

def handle_market(args: List[str], pair: str = 'USDT-COP') -> str:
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
        "",
        f"💡 <i>El MPI mide la agresividad competitiva mediante análisis de microestructura.</i>"
    ]
    
    return "\n".join(lines) + processor.ai_meta(data)
