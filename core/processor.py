import json
import statistics
from core.app_config import fmt


def format_num(val, dec=2):
    """Formatea número con separadores de miles y decimales fijos."""
    try:
        return f"{float(val):,.{dec}f}".replace(",", "X").replace(".", ",").replace("X", ".")
    except (TypeError, ValueError):
        return str(val)


def format_vol(val):
    """Formatea volumen USDT (miles sin decimales si es grande)."""
    try:
        v = float(val)
        if v >= 1000:
            return f"{v:,.0f}".replace(",", "X").replace(".", ",").replace("X", ".")
        return f"{v:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
    except (TypeError, ValueError):
        return str(val)


def ai_meta(data_dict: dict, user_id: str = None) -> str:
    """
    Metadatos para IA totalmente discretos (v4.2).
    Si se proporciona user_id, registra el evento en el historial del usuario.
    """
    try:
        if user_id:
            from services.ai.context import register_ai_event
            register_ai_event(user_id, data_dict)

        json_str = json.dumps(data_dict, separators=(',', ':'), ensure_ascii=False)
        # Separador invisible (Braille blank) + Spoiler con tag mínimo
        return f"\n\n\u2800<tg-spoiler>AI:{json_str}</tg-spoiler>"
    except Exception:
        return ""


def analyze_ads(pair, buy_ads, sell_ads):
    """Calcula métricas básicas de spread y volumen"""
    if not buy_ads or not sell_ads:
        return None

    buy_prices = [float(ad["price"]) for ad in buy_ads]
    sell_prices = [float(ad["price"]) for ad in sell_ads]

    avg_buy = sum(buy_prices) / len(buy_prices)
    avg_sell = sum(sell_prices) / len(sell_prices)
    spread = ((avg_sell - avg_buy) / avg_buy) * 100

    return {
        "pair": pair,
        "avg_buy": avg_buy,
        "avg_sell": avg_sell,
        "spread_pct": spread,
        "count_buy": len(buy_ads),
        "count_sell": len(sell_ads)
    }
