from typing import List
from collections import defaultdict
from core.ram_window import get_global
from core.processor import format_vol, ai_meta
from datetime import datetime

def handle_volume(args: List[str], pair: str = 'USDT-COP', user_id: str = None) -> str:
    """Análisis de volumen y rotación (Smart Money)."""
    token = (" ".join(args)).strip().lower() if args else ''
    
    if token == 'flow':
        return handle_volume_flow(pair, user_id=user_id)

    return _handle_volume_static(pair, user_id=user_id)

def _handle_volume_static(pair: str, user_id: str = None) -> str:
    rw = get_global()
    if not rw:
        return "⚠️ RAM no inicializada. Inicia el worker."

    with rw.lock:
        dq = rw.pair_index.get(pair)
        if not dq:
            return f"⚠️ No hay datos para {pair}"

        snap = dq[-1]
        buys = [a for a in snap.ads if a.side == 'buy']
        sells = [a for a in snap.ads if a.side == 'sell']

        vol_buy = sum(a.quantity for a in buys)
        vol_sell = sum(a.quantity for a in sells)

    ratio = vol_buy / vol_sell if vol_sell > 0 else 0
    if ratio > 1.5:
        trend = " sesgo hacia el lado de COMPRA 📈"
    elif ratio < 0.6:
        trend = " sesgo hacia el lado de VENTA 📉"
    else:
        trend = " balance estadístico ⚖️"
        
    merchant_vols = {}
    total_market_vol = vol_buy + vol_sell
    
    for ad in (buys + sells):
        m = ad.merchant
        merchant_vols[m] = merchant_vols.get(m, 0) + ad.quantity
    
    sorted_merchants = sorted(merchant_vols.items(), key=lambda x: x[1], reverse=True)

    lines = [
        f"📊 <b>ANÁLISIS DE VOLUMEN</b> ({pair})",
        "",
        f"💰 <b>Liquidez Expuesta:</b>",
        f"• Compra: <b>{format_vol(vol_buy)} USDT</b>",
        f"• Venta: <b>{format_vol(vol_sell)} USDT</b>",
        f"• Total: <b>{format_vol(total_market_vol)} USDT</b>",
        "",
        f"🔄 <b>Ratio B/S: {ratio:.2f}</b>",
        f"Análisis: {trend}",
        "",
        "👑 <b>Dominancia de Mercado (Top 5):</b>"
    ]

    for i, (m, v) in enumerate(sorted_merchants[:5], 1):
        share = (v / total_market_vol * 100) if total_market_vol > 0 else 0
        lines.append(
            f"{i}. <code>@{m[:10]:<10}</code> <b>{format_vol(v):>8}</b> ({share:>4.1f}%)"
        )

    lines.append("\n🎯 <b>Ads con Mayor Liquidez:</b>")
    all_ads_sorted = sorted(buys + sells, key=lambda a: a.quantity, reverse=True)
    for i, ad in enumerate(all_ads_sorted[:3], 1):
        side_label = "BUY" if ad.side == 'buy' else "SELL"
        lines.append(
            f"• <code>@{ad.merchant[:10]:<10}</code> <b>{format_vol(ad.quantity):>8}</b> ({side_label})")

    meta = {
        "type": "volume_analysis",
        "vol_buy": vol_buy,
        "vol_sell": vol_sell,
        "ratio": ratio,
        "top_share": (sorted_merchants[0][1]/total_market_vol) if sorted_merchants and total_market_vol > 0 else 0
    }

    return "\n".join(lines) + ai_meta(meta, user_id)

def handle_volume_flow(pair: str, user_id: str = None) -> str:
    """Análisis de Rotación de Flujo Real (v3.1)."""
    rw = get_global()
    if not rw: return "⚠️ RAM no disponible."
    
    flow = rw.get_flow_rotation(pair)
    if "error" in flow:
        return f"⚠️ {flow['error']}. Se requieren al menos 2 snapshots."

    total_r = flow['total_rotated']
    total_vol = total_r['buy'] + total_r['sell']
    velocity = flow['velocity_usdt_min']
    ratio = flow['ratio']
    
    lines = [
        f"🌊 <b>REAL FLOW ROTATION</b> ({pair})",
        f"<i>Análisis de consumo efectivo (última hora)</i>",
        "",
        f"💸 <b>Volumen Rotado Total:</b>",
        f"• Compra: <b>{format_vol(total_r['buy'])} USDT</b>",
        f"• Venta:  <b>{format_vol(total_r['sell'])} USDT</b>",
        "",
        f"⚡ <b>Velocidad de Flujo (USDT/min):</b>",
        f"• Buy Flow:  <b>{format_vol(velocity['buy'])}</b>",
        f"• Sell Flow: <b>{format_vol(velocity['sell'])}</b>",
        "",
        f"🎫 <b>Segmentación por Ticket (Rotación):</b>",
    ]

    for side in ['buy', 'sell']:
        t = flow.get('tickets', {}).get(side, {})
        side_l = "Compra" if side == 'buy' else "Venta"
        retail = t.get('RETAIL', 0)
        inst = t.get('INSTITUTIONAL', 0)
        total = sum(t.values()) or 1
        lines.append(f"• {side_l}: Retail {retail/total*100:>2.0f}% | Inst {inst/total*100:>2.0f}%")

    lines.append("")
    lines.append(f"📊 <b>Distribución por Posición:</b>")

    # Visual Distribution por bloques
    for b in range(1, 11): 
        b_buy = flow['blocks']['buy'].get(b, 0)
        b_sell = flow['blocks']['sell'].get(b, 0)
        
        max_b = max(max(flow['blocks']['buy'].values() or [1]), max(flow['blocks']['sell'].values() or [1]))
        bar_buy = "█" * int((b_buy / max_b) * 10) if max_b > 0 else ""
        bar_sell = "░" * int((b_sell / max_b) * 10) if max_b > 0 else ""
        
        label = f"{(b-1)*10+1:2d}-{b*10:3d}"
        if b_buy > 0 or b_sell > 0:
            lines.append(f"<code>{label}</code> | 🟢{bar_buy:<10} 🔴{bar_sell:<10}")

    lines.append("")
    lines.append(f"🔄 <b>Ratio de Rotación:</b>")
    lines.append(f"• Buy:  <b>{ratio['buy']*100:.1f}%</b> de la liq. expuesta")
    lines.append(f"• Sell: <b>{ratio['sell']*100:.1f}%</b> de la liq. expuesta")
    
    info = {
        "type": "flow_rotation",
        "total": total_vol,
        "velocity_buy": velocity['buy'],
        "velocity_sell": velocity['sell']
    }
    
    return "\n".join(lines) + ai_meta(info, user_id)
