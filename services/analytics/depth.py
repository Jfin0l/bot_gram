from typing import List, Optional, Tuple
from statistics import mean
from core.ram_window import get_global
from core.processor import format_num, format_vol, ai_meta
from core import app_config
import hashlib


def calculate_slippage(ads, target_usdt: float) -> Tuple[Optional[float], float]:
    """Calcula el precio promedio efectivo y el slippage (%) para ejecutar `target_usdt`.

    Convención del libro en bot_gram:
    - side='buy'  (Tab Compra): merchants vendiendo USDT; mejor precio = menor (ascendente).
    - side='sell' (Tab Venta):  merchants comprando USDT; mejor precio = mayor (descendente).

    Si la liquidez total disponible es menor que `target_usdt`, retorna `(None, total_vol)`.
    """
    if not ads or target_usdt <= 0:
        return None, 0.0

    effective_ads = sorted(ads, key=lambda a: a.price, reverse=(ads[0].side == 'sell'))
    total_vol = 0.0
    total_cost = 0.0

    for ad in effective_ads:
        if total_vol >= target_usdt:
            break
        qty = min(float(ad.quantity), target_usdt - total_vol)
        if qty <= 0:
            continue
        total_vol += qty
        total_cost += qty * float(ad.price)

    if total_vol < target_usdt or total_vol <= 0:
        return None, total_vol

    avg_price = total_cost / total_vol
    top1_price = float(effective_ads[0].price)
    if top1_price <= 0:
        return avg_price, 0.0
    slippage = abs((avg_price / top1_price - 1.0) * 100.0)
    return avg_price, slippage


def handle_depth(args: List[str], pair: str = 'USDT-COP', user_id: str = None) -> str:
    """Análisis de profundidad de mercado, deslizamiento y muros de liquidez."""
    rw = get_global()
    if not rw:
        return "⚠️ RAM no inicializada. Inicia el worker."

    token = args[0].lower() if args else ""
    bank_filter = token if token and token != 'muro' else None

    with rw.lock:
        dq = rw.pair_index.get(pair)
        if not dq:
            return f"⚠️ No hay datos para {pair}"

        snap = dq[-1]
        
        # Aplicar filtro de banco si existe
        if bank_filter:
            filtered_ads = [a for a in snap.ads if bank_filter in (a.payment_method or '').lower()]
            if not filtered_ads:
                return f"⚠️ No hay anuncios activos para el banco: <b>{bank_filter.upper()}</b> en {pair}"
            target_ads = filtered_ads
        else:
            target_ads = snap.ads

        # BUY: Ascendente (quien menos paga a quien más paga)
        buys = sorted([a for a in target_ads if a.side == 'buy'],
                      key=lambda a: a.price)
        # SELL: Descendente (quien más cobra a quien menos cobra)
        sells = sorted([a for a in target_ads if a.side == 'sell'],
                       key=lambda a: a.price, reverse=True)

    def find_walls(ads, side):
        cfg = app_config.DETECTORS.get('depth', {})
        min_wall = cfg.get('wall_threshold_usdt', 25000.0)
        multiplier = cfg.get('wall_multiplier', 3.0)
        
        if not ads: return []
        
        volumes = [a.quantity for a in ads[:10]]
        avg_vol_top10 = mean(volumes) if len(volumes) >= 5 else 1000
        walls = []
        for i, ad in enumerate(ads[:50]): # Buscamos en el top 50
            # Definición de Muro (>5% del total de liquidez inmediata o Multiplier)
            is_wall = ad.quantity >= min_wall or ad.quantity >= (avg_vol_top10 * multiplier)
            if is_wall:
                # Generar Fingerprint del Mercante (MD5 corto del ID)
                fingerprint = hashlib.md5(str(ad.merchant_id).encode()).hexdigest()[:6].upper()
                # Clasificación empírica: Si tiene ID y volumen masivo repentino -> Bot
                # Aquí usamos una métrica simple: si el volumen es > 5x el promedio -> Bot
                classification = "🤖 Bot-driven" if ad.quantity > (avg_vol_top10 * 5) else "👤 Orgánico"
                walls.append({
                    "pos": i+1,
                    "ad": ad,
                    "fingerprint": fingerprint,
                    "class": classification
                })
        return walls

    # Caso específico de solo muros
    if token == 'muro':
        buy_walls = find_walls(buys, 'buy')
        sell_walls = find_walls(sells, 'sell')
        
        lines = [f"🧱 <b>MUROS DE LIQUIDEZ DETECTADOS</b> ({pair})", ""]
        
        if not buy_walls and not sell_walls:
            return f"✅ No se detectan muros de liquidez significativos en {pair} (Top 50)."

        if buy_walls:
            lines.append("🟢 <b>Muros en Compra (Soportes):</b>")
            for w in buy_walls:
                ad = w['ad']
                lines.append(f"• Pos #{w['pos']}: <b>{format_vol(ad.quantity)} USDT</b> a {format_num(ad.price)}\n  Fingerprint: <code>{w['fingerprint']}</code> | {w['class']}")
            lines.append("")

        if sell_walls:
            lines.append("🔴 <b>Muros en Venta (Resistencias):</b>")
            for w in sell_walls:
                ad = w['ad']
                lines.append(f"• Pos #{w['pos']}: <b>{format_vol(ad.quantity)} USDT</b> a {format_num(ad.price)}\n  Fingerprint: <code>{w['fingerprint']}</code> | {w['class']}")
        
        return "\n".join(lines) + ai_meta({"type": "muros", "pair": pair, "buy_walls": len(buy_walls), "sell_walls": len(sell_walls)}, user_id)

    # Cálculo de Estado Térmico basado en Slippage de 10k USDT
    avg_p_buy, slip_buy = calculate_slippage(sells, 10000)
    if avg_p_buy is None:
        slip_buy = 2.0  # castigo por falta de liquidez
    
    if slip_buy < 0.15:
        thermal = "❄️ COLD (Liquidación profunda/Estable)"
    elif slip_buy < 0.45:
        thermal = "⚖️ NORMAL (Liquidez estándar)"
    else:
        thermal = "🔥 HOT (Iliquidez / Deslizamiento Crítico)"

    amounts = [1000, 5000, 10000, 50000]
    lines = [
        f"🌊 <b>PROFUNDIDAD Y SLIPPAGE</b> ({pair})",
        "",
        f"🌡️ <b>ESTADO TÉRMICO: {thermal}</b>",
        "",
        "<b>Liquidando USDT (Venta):</b>",
        "<code>Monto     Precio Eff   Slippage</code>"
    ]

    for amt in amounts:
        avg_p, slip = calculate_slippage(buys, amt)
        if avg_p:
            lines.append(f"<code>{amt:>5}$   {format_num(avg_p, 0):>11}   {slip:>7.2f}%</code>")
        else:
            lines.append(f"<code>{amt:>5}$   Sin liq. (Max: {slip:,.0f})</code>")

    lines.append("\n<b>Obteniendo USDT (Compra):</b>")
    lines.append("<code>Monto     Precio Eff   Slippage</code>")

    for amt in amounts:
        avg_p, slip = calculate_slippage(sells, amt)
        if avg_p:
            lines.append(f"<code>{amt:>5}$   {format_num(avg_p, 0):>11}   {slip:>7.2f}%</code>")
        else:
            lines.append(f"<code>{amt:>5}$   Sin liq. (Max: {slip:,.0f})</code>")

    # Resumen de muros
    buy_walls = find_walls(buys, 'buy')
    sell_walls = find_walls(sells, 'sell')
    if buy_walls or sell_walls:
        lines.append("\n🧱 <b>Muros detectados:</b>")
        if buy_walls: lines.append(f"• {len(buy_walls)} Soportes (BUY)")
        if sell_walls: lines.append(f"• {len(sell_walls)} Resistencias (SELL)")
        lines.append("<i>Usa <code>/depth muro</code> para ver detalles.</i>")

    return "\n".join(lines) + ai_meta({"type": "depth_analysis", "pair": pair, "thermal": thermal, "buys_walls": len(buy_walls), "sell_walls": len(sell_walls)}, user_id)
