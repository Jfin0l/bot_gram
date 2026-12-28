# exchanges/bybit.py
import requests
import logging
import statistics
import time
import random
from typing import List, Tuple, Dict, Any
from .interface import ExchangeInterface

log = logging.getLogger(__name__)

MIN_AD_QUANTITY_USDT = 10.0
MAX_PRICE_DEVIATION_PCT = 0.10  # +/-10% respecto a la mediana del lado

# Mapeo legible de los IDs numéricos más frecuentes de métodos de pago en Bybit P2P (COP / VES / globales).
# Si aparece un ID nuevo no registrado aquí, se conserva el ID original como fallback.
BYBIT_PAYMENT_MAP: Dict[str, str] = {
    # Globales
    "14": "Bank Transfer",
    # Colombia (COP)
    "126": "Bancolombia",
    "209": "Nequi",
    "236": "Daviplata",
    "142": "Davivienda",
    "703": "Bre-B",
    "243": "BBVA Colombia",
    "276": "Banco de Bogotá",
    "268": "PSE",
    "740": "Nu Colombia",
    # Venezuela (VES)
    "130": "Pago Móvil",
    "137": "Banesco",
    "302": "Banco de Venezuela",
    "316": "Mercantil",
    "318": "BBVA Provincial",
    "320": "BNC",
    "321": "Bancamiga",
    # Perú (PEN)
    "227": "BCP",
    "233": "Interbank",
    "255": "Yape",
    "256": "Plin",
    "232": "BBVA Perú",
    "253": "Scotiabank Perú",
    # México (MXN)
    "64": "SPEI",
    "146": "BBVA México",
    "152": "STP",
    "145": "Banorte",
    "148": "Santander México",
    "149": "Citibanamex",
    "741": "Nu México",
}


def map_bybit_payment(payment_id: str) -> str:
    """Traduce un ID numérico de método de pago de Bybit a nombre legible (fallback: el mismo ID)."""
    key = str(payment_id).strip()
    return BYBIT_PAYMENT_MAP.get(key, key)


def _is_flag_true(val: Any) -> bool:
    """Evalúa banderas booleanas de Bybit que pueden llegar como bool, int o 'Y'/'N'."""
    if isinstance(val, bool):
        return val
    if isinstance(val, (int, float)):
        return val != 0
    if isinstance(val, str):
        return val.strip().upper() in ("1", "TRUE", "Y", "YES")
    return False


def _filter_price_outliers(ads: List[Dict[str, Any]], max_dev: float = MAX_PRICE_DEVIATION_PCT) -> List[Dict[str, Any]]:
    """Descarta anuncios con precios trampa/atípicos extremos respecto a la mediana del lado."""
    if len(ads) < 3:
        return ads
    median_price = statistics.median(a["price"] for a in ads)
    if median_price <= 0:
        return ads
    low = median_price * (1.0 - max_dev)
    high = median_price * (1.0 + max_dev)
    filtered = [a for a in ads if low <= a["price"] <= high]
    return filtered or ads

class BybitExchange(ExchangeInterface):
    @property
    def name(self) -> str:
        return "Bybit"

    def get_ads(self, fiat: str, asset: str = "USDT", min_ads: int = 100) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        # "1" (Buy) y "0" (Sell) dictan el lado comercial en Bybit
        buy_data = self._fetch_ads("1", fiat, asset, min_ads=min_ads)
        sell_data = self._fetch_ads("0", fiat, asset, min_ads=min_ads)
        
        return self._simplify(buy_data, "buy"), self._simplify(sell_data, "sell")

    def _fetch_ads(self, side: str, fiat: str, asset: str, min_ads: int = 100) -> List[Dict]:
        url = "https://api2.bybit.com/fiat/otc/item/online"
        headers = {
            "Accept": "application/json",
            "Content-Type": "application/json",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
        }
        collected = []
        page_size = 50 # 50 anuncios por página para optimizar llamadas
        
        try:
            max_pages = (min_ads // page_size) + (1 if min_ads % page_size > 0 else 0)
            
            for page in range(1, max_pages + 1):
                payload = {
                    "tokenId": asset,
                    "currencyId": fiat,
                    "side": side,
                    "page": str(page),
                    "size": str(page_size), # Por compatibilidad
                    "pageSize": str(page_size),
                    "payment": [],
                    "amount": ""
                }
                
                # Jitter para rate limit (delay pseudoaleatorio)
                if page > 1:
                    time.sleep(random.uniform(0.5, 1.5))

                r = requests.post(url, headers=headers, json=payload, timeout=10)
                r.raise_for_status()
                res = r.json()
                
                # Bybit retorna la respuesta dentro de "result" -> "items" (o en la raíz según v5)
                # "ret_code": 0 indica éxito
                if res.get("ret_code", res.get("retCode", -1)) != 0:
                    log.error(f"❌ Error API Bybit {side}-{fiat}: {res.get('ret_msg', res.get('retMsg', 'Unknown'))}")
                    break
                
                result = res.get("result", {})
                # En algunas versiones de Bybit el campo es 'data' y luego 'items'
                data = result.get("items") or result.get("data", {}).get("items", [])
                
                if not data:
                    break
                
                collected.extend(data)
                
                if len(collected) >= min_ads or len(collected) >= 500:
                    break

            side_str = "BUY" if side == "1" else "SELL"
            log.info(f"✅ Bybit: {len(collected)} anuncios recolectados para {side_str}-{asset}-{fiat} ({page} páginas)")
            return collected

        except Exception as e:
            log.error(f"❌ Error en Bybit {side}-{asset}-{fiat}: {e}")
            return collected

    def _simplify(self, raw_list: List[Dict], side: str) -> List[Dict]:
        ads = []
        for item in raw_list:
            if not isinstance(item, dict):
                continue
            try:
                # Descartar anuncios bloqueados, baneados, promocionales (discountAd) o no comerciables
                if _is_flag_true(item.get("ban")) or _is_flag_true(item.get("baned")) or _is_flag_true(item.get("blocked")):
                    continue
                if item.get("isTradable") is False or _is_flag_true(item.get("discountAd")):
                    continue

                # Extraemos campos básicos con valores por defecto
                ad_id = str(item.get("id", item.get("orderNo", "N/A")))
                price = float(item.get("price") or 0)
                qty = float(item.get("lastQuantity", item.get("quantity", 0)) or 0)
                min_amt = float(item.get("minAmount") or 0)
                max_amt = float(item.get("maxAmount") or 0)
                merchant_name = str(item.get("nickName", "N/A"))
                merchant_id = str(item.get("userId", item.get("accountId", "N/A")))

                # Descartar precios inválidos, liquidez/montos irrisorios (< 10 USDT) o límites invertidos
                if price <= 0 or qty < MIN_AD_QUANTITY_USDT:
                    continue
                if max_amt > 0 and (max_amt / price) < MIN_AD_QUANTITY_USDT:
                    continue
                if max_amt > 0 and min_amt > max_amt:
                    continue

                # Payment Methods Handling + traducción de IDs numéricos
                payment_methods: List[str] = []
                raw_payments = item.get("payments", [])
                if isinstance(raw_payments, list):
                    for p in raw_payments:
                        label = ""
                        if isinstance(p, dict):
                            raw_name = str(p.get("paymentName") or p.get("paymentType") or "").strip()
                            label = map_bybit_payment(raw_name) if raw_name else ""
                        elif p is not None:
                            label = map_bybit_payment(str(p))
                        if label and label not in payment_methods:
                            payment_methods.append(label)

                if not payment_methods:
                    continue

                ads.append({
                    'ad_id': ad_id,
                    'price': price,
                    'quantity': qty,
                    'merchant_name': merchant_name,
                    'merchant_id': merchant_id,
                    'min_limit': min_amt,
                    'max_limit': max_amt,
                    'payment_method': ", ".join(payment_methods),
                    'side': side
                })
            except Exception:
                continue
        return _filter_price_outliers(ads)
