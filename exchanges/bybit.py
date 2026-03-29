# exchanges/bybit.py
import requests
import logging
import time
import random
from typing import List, Tuple, Dict, Any
from .interface import ExchangeInterface

log = logging.getLogger(__name__)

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
            log.info(f"✅ Bybit: {len(collected)} anuncios recolectados para {side_str}-{fiat} ({page} páginas)")
            return collected

        except Exception as e:
            log.error(f"❌ Error en Bybit {side}-{fiat}: {e}")
            return collected

    def _simplify(self, raw_list: List[Dict], side: str) -> List[Dict]:
        ads = []
        for item in raw_list:
            if not isinstance(item, dict):
                continue
            try:
                # Extraemos campos básicos con valores por defecto
                ad_id = str(item.get("id", item.get("orderNo", "N/A")))
                price = item.get("price", 0)
                qty = item.get("lastQuantity", item.get("quantity", 0))
                min_amt = item.get("minAmount", 0)
                max_amt = item.get("maxAmount", 0)
                merchant_name = str(item.get("nickName", "N/A"))
                merchant_id = str(item.get("userId", item.get("accountId", "N/A")))
                
                # Payment Methods Handling
                payment_methods = []
                raw_payments = item.get("payments", [])
                if isinstance(raw_payments, list):
                    for p in raw_payments:
                        if isinstance(p, dict):
                            payment_methods.append(str(p.get("paymentName", "")))
                        elif isinstance(p, str):
                            payment_methods.append(p)
                
                ads.append({
                    'ad_id': ad_id,
                    'price': float(price or 0),
                    'quantity': float(qty or 0),
                    'merchant_name': merchant_name,
                    'merchant_id': merchant_id,
                    'min_limit': float(min_amt or 0),
                    'max_limit': float(max_amt or 0),
                    'payment_method': ", ".join(filter(None, payment_methods)) or "N/A",
                    'side': side
                })
            except Exception:
                continue
        return ads
