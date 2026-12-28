# exchanges/binance.py
import requests
import logging
import statistics
from typing import List, Tuple, Dict, Any
from .interface import ExchangeInterface

log = logging.getLogger(__name__)

MIN_AD_QUANTITY_USDT = 10.0
MAX_PRICE_DEVIATION_PCT = 0.10  # +/-10% respecto a la mediana del lado


def _filter_price_outliers(ads: List[Dict[str, Any]], max_dev: float = MAX_PRICE_DEVIATION_PCT) -> List[Dict[str, Any]]:
    """Descarta anuncios con precios atípicos extremos respecto a la mediana del lado."""
    if len(ads) < 3:
        return ads
    median_price = statistics.median(a["price"] for a in ads)
    if median_price <= 0:
        return ads
    low = median_price * (1.0 - max_dev)
    high = median_price * (1.0 + max_dev)
    filtered = [a for a in ads if low <= a["price"] <= high]
    return filtered or ads

class BinanceExchange(ExchangeInterface):
    @property
    def name(self) -> str:
        return "Binance"

    def get_ads(self, fiat: str, asset: str = "USDT", min_ads: int = 100) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        buy_data = self._fetch_ads("BUY", fiat, asset, min_ads=min_ads)
        sell_data = self._fetch_ads("SELL", fiat, asset, min_ads=min_ads)
        
        return self._simplify(buy_data, "buy"), self._simplify(sell_data, "sell")

    def _fetch_ads(self, tradeType: str, fiat: str, asset: str, min_ads: int = 100) -> List[Dict]:
        url = "https://p2p.binance.com/bapi/c2c/v2/friendly/c2c/adv/search"
        headers = {
            "Accept": "application/json",
            "Content-Type": "application/json",
            "User-Agent": "Mozilla/5.0 (X11; Linux x86_64)"
        }
        collected = []
        rows_per_page = 20 # Binance limita a 20 por petición. Usamos el máximo permitido.
        
        try:
            # Calculamos cuántas páginas de 20 necesitamos para llegar al mínimo (ej. 100 = 5 páginas)
            max_pages = (min_ads // rows_per_page) + (1 if min_ads % rows_per_page > 0 else 0)
            
            for page in range(1, max_pages + 1):
                payload = {
                    "page": page,
                    "rows": rows_per_page,
                    "asset": asset,
                    "tradeType": tradeType,
                    "fiat": fiat,
                    "publisherType": None,
                    "merchantCheck": False
                }
                r = requests.post(url, headers=headers, json=payload, timeout=10)
                r.raise_for_status()
                res = r.json()
                data = res.get("data", [])
                
                if not data: 
                    # Si data es null o vacío, dejamos de pedir páginas
                    break
                
                collected.extend(data)
                
                # Tope de seguridad dinámico pero amplio
                if len(collected) >= min_ads or len(collected) >= 500: 
                    break
            
            log.info(f"✅ Binance: {len(collected)} anuncios recolectados para {tradeType}-{asset}-{fiat} ({page} páginas)")
            return collected
        except Exception as e:
            log.error(f"❌ Error en Binance {tradeType}-{asset}-{fiat}: {e}")
            return collected

    def _simplify(self, raw_list: List[Dict], side: str) -> List[Dict]:
        ads = []
        for item in raw_list:
            if not isinstance(item, dict):
                continue
            try:
                adv = item.get("adv", {}) or {}
                advertiser = item.get("advertiser", {}) or {}

                # Descartar anuncios no comerciables, ocultos o exclusivos/promocionales
                if adv.get("isTradable") is False:
                    continue
                if item.get("privilegeType") not in (None, 0, "") or adv.get("privilegeType") not in (None, 0, ""):
                    continue
                if adv.get("invisibleReason") or adv.get("invisibleType"):
                    continue

                price = float(adv["price"])
                qty = float(adv.get("tradableQuantity") or adv.get("surplusAmount") or 0)
                min_limit = float(adv.get("minSingleTransAmount") or 0)
                max_limit = float(adv.get("dynamicMaxSingleTransAmount") or 0)

                # Descartar precios inválidos, liquidez/montos irrisorios (< 10 USDT) o límites invertidos
                if price <= 0 or qty < MIN_AD_QUANTITY_USDT:
                    continue
                if max_limit > 0 and (max_limit / price) < MIN_AD_QUANTITY_USDT:
                    continue
                if max_limit > 0 and min_limit > max_limit:
                    continue

                methods = [
                    m.get("tradeMethodName", "").strip()
                    for m in (adv.get("tradeMethods") or [])
                    if isinstance(m, dict) and m.get("tradeMethodName")
                ]
                ads.append({
                    'ad_id': str(adv.get("advNo", "N/A")),
                    'price': price,
                    'quantity': qty,
                    'merchant_name': advertiser.get("nickName", advertiser.get("nick", "N/A")),
                    'merchant_id': advertiser.get("userNo", "N/A"),
                    'min_limit': min_limit,
                    'max_limit': max_limit,
                    'payment_method': ", ".join(methods) or "N/A",
                    'side': side
                })
            except Exception:
                continue
        return _filter_price_outliers(ads)
