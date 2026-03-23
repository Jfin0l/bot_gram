import math
import statistics
from core import db
from datetime import datetime, timezone


def _extract_prices_and_vols(raw_list):
    precios = []
    volums = []
    if not raw_list:
        return precios, volums
    try:
        for item in raw_list:
            # item expected to be a Binance 'adv' dict inside the data list
            adv = item.get("adv", {}) if isinstance(item, dict) else {}
            precio = float(adv.get("price", 0) or 0)
            volumen = float(adv.get("dynamicMaxSingleTransAmount", 0) or 0)
            precios.append(precio)
            volums.append(volumen)
    except Exception:
        pass
    return precios, volums


def _analyze_list(precios, volums, config):
    if not precios:
        return {
            "avg": None,
            "avg_ponderado": None,
            "desv_std": None,
            "coef_var": None,
            "outliers": None,
            "min": None,
            "max": None,
            "raw_count": 0,
        }

    n = len(precios)
    avg_simple = sum(precios) / n
    if config.get("ponderacion_volumen", False) and sum(volums) > 0:
        avg_ponderado = sum(
            p * v for p, v in zip(precios, volums)) / sum(volums)
    else:
        avg_ponderado = avg_simple

    # stdev
    if n > 1:
        mean = avg_simple
        var = sum((p - mean) ** 2 for p in precios) / (n - 1)
        desv_std = math.sqrt(var)
    else:
        desv_std = 0

    coef_var = (desv_std / avg_simple) * \
        100 if avg_simple and avg_simple != 0 else 0

    limite_sup = avg_simple * (1 + config.get("limite_outlier", 0.025))
    limite_inf = avg_simple * (1 - config.get("limite_outlier", 0.025))
    precios_filtrados = [p for p in precios if limite_inf <= p <= limite_sup]
    outliers = len(precios) - len(precios_filtrados)

    return {
        "avg": round(avg_simple, 6),
        "avg_ponderado": round(avg_ponderado, 6),
        "desv_std": round(desv_std, 6),
        "coef_var": round(coef_var, 4),
        "outliers": outliers,
        "min": min(precios),
        "max": max(precios),
        "raw_count": n,
    }


def _build_data_structure(fiats_data: dict, config: dict):
    # Para tasas usamos una ventana profunda (posiciones 40-60)
    start, end = 40, 60

    def extract_prices_deep(lista):
        try:
            if not lista: return []
            if hasattr(lista[0], 'price'):
                sub_list = lista[start:end] or lista[10:30]
                return [float(x.price) for x in sub_list]
            sub_list = lista[start:end] or lista[10:30]
            prices = [float(x.get("adv", {}).get("price"))
                      for x in sub_list if (x and x.get("adv"))]
            return prices
        except Exception:
            return []

    def get_stable_avg(prices):
        if not prices:
            return None
        return statistics.median(prices)

    def to_raw(lista):
        if not lista:
            return []
        if hasattr(lista[0], 'price'):
            return [{"adv": {"price": x.price, "dynamicMaxSingleTransAmount": x.quantity}} for x in lista]
        return lista

    res = {
        "timestamps": {"utc": datetime.now(timezone.utc).isoformat()},
        "tasas_remesas": {},
        "analisis": {},
        "arbitraje": {},
        "raw": {}
    }

    # Procesar cada moneda dinámicamente
    for fiat, sides in fiats_data.items():
        buy = sides.get('buy', [])
        sell = sides.get('sell', [])
        
        avg_buy = get_stable_avg(extract_prices_deep(buy))
        avg_sell = get_stable_avg(extract_prices_deep(sell))
        
        precios_b, vol_b = _extract_prices_and_vols(to_raw(buy))
        precios_s, vol_s = _extract_prices_and_vols(to_raw(sell))
        
        info_buy = _analyze_list(precios_b, vol_b, config)
        info_sell = _analyze_list(precios_s, vol_s, config)
        
        res[fiat] = {
            "promedio_buy_tasa": avg_buy,
            "promedio_sell_tasa": avg_sell,
            "raw_count": len(buy) + len(sell),
        }
        res["analisis"][f"{fiat.lower()}_buy"] = info_buy
        res["analisis"][f"{fiat.lower()}_sell"] = info_sell
        res["raw"][f"{fiat.lower()}_buy_raw"] = buy
        res["raw"][f"{fiat.lower()}_sell_raw"] = sell

    # Lógica específica de Remesas COP <-> VES (Legacy & Arbitraje)
    if "COP" in res and "VES" in res:
        avg_cop_buy = res["COP"]["promedio_buy_tasa"]
        avg_cop_sell = res["COP"]["promedio_sell_tasa"]
        avg_ves_buy = res["VES"]["promedio_buy_tasa"]
        avg_ves_sell = res["VES"]["promedio_sell_tasa"]

        if avg_cop_buy and avg_ves_sell:
            res["tasas_remesas"]["cop_ves_5pct"] = (avg_cop_buy / avg_ves_sell * 1.05)
            res["tasas_remesas"]["cop_ves_10pct"] = (avg_cop_buy / avg_ves_sell * 1.10)
        
        if avg_ves_buy and avg_cop_sell:
            res["tasas_remesas"]["ves_cop_5pct"] = (avg_ves_buy / avg_cop_sell * 1.05)

        # Arbitraje P2P
        fee = 0.0016
        if avg_cop_buy and avg_ves_sell:
            tasa_p2p = (avg_cop_buy * (1 + fee)) / (avg_ves_sell * (1 - fee))
            res["arbitraje"]["tasa_p2p"] = tasa_p2p
            if res["tasas_remesas"].get("cop_ves_5pct"):
                eff = (tasa_p2p / res["tasas_remesas"]["cop_ves_5pct"] - 1) * 100
                res["arbitraje"]["eficiencia_pct"] = eff
                res["arbitraje"]["orientacion"] = "P2P más barato" if eff < 0 else "Remesa más barata"

    return res


def build_data_from_db(config: dict):
    """Construye el mismo diccionario de salida que antes, pero leyendo la última entrada guardada."""
    fiats = list(config.get("monedas", {}).keys()) or ["COP", "VES"]
    fiats_data = {}
    for fiat in fiats:
        fiats_data[fiat] = {}
        for tt in ("BUY", "SELL"):
            rows = db.fetch_latest_raw(exchange=None, fiat=fiat, trade_type=tt, limit=1)
            fiats_data[fiat][tt.lower()] = rows[0]["raw"] if rows else []

    return _build_data_structure(fiats_data, config)


def build_data_from_ram(config: dict):
    from core.ram_window import get_global
    rw = get_global()
    if not rw:
        return None

    fiats = list(config.get("monedas", {}).keys()) or ["COP", "VES"]
    fiats_data = {}
    with rw.lock:
        def get_ads(pair, side):
            dq = rw.pair_index.get(pair)
            if not dq: return []
            return [a for a in dq[-1].ads if a.side == side]

        for fiat in fiats:
            fiats_data[fiat] = {
                'buy': get_ads(f'USDT-{fiat}', 'buy'),
                'sell': get_ads(f'USDT-{fiat}', 'sell')
            }

    valid = any(sides['buy'] or sides['sell'] for sides in fiats_data.values())
    if not valid:
        return None
    return _build_data_structure(fiats_data, config)
