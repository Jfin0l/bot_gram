from __future__ import annotations
import threading
from collections import deque, defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import List, Dict, Optional, Callable, Tuple
import traceback
import logging
import concurrent.futures

from core.app_config import WINDOW_SECONDS

logger = logging.getLogger(__name__)

# detectors (optional imports)
try:
    from core.detectors.volatility import detect_volatility
except Exception:
    detect_volatility = None
try:
    from core.detectors.liquidity import detect_liquidity
except Exception:
    detect_liquidity = None
try:
    from core.detectors.merchant import detect_merchant_activity
except Exception:
    detect_merchant_activity = None
try:
    from core.detectors.merchant_intel import detect_merchant_intel
except Exception:
    detect_merchant_intel = None

from core.detectors.persistence import process_ad_persistence


@dataclass
class Ad:
    __slots__ = ('price', 'quantity', 'merchant', 'side', 'min_limit', 'max_limit', 'payment_method', 'merchant_id', 'ad_id')
    price: float
    quantity: float
    merchant: str
    side: str  # 'buy' or 'sell'
    min_limit: float
    max_limit: float
    payment_method: str
    merchant_id: str = "N/A"
    ad_id: str = "N/A"


@dataclass
class Snapshot:
    __slots__ = ('timestamp', 'pair', 'exchange', 'ads', 'metadata')
    timestamp: datetime
    pair: str
    exchange: str = "binance"
    ads: List[Ad] = field(default_factory=list)
    metadata: Dict = field(default_factory=dict)


@dataclass
class MetricsCache:
    top_buy_price: Optional[float] = None
    top_sell_price: Optional[float] = None
    total_volume: float = 0.0
    sample_count: int = 0
    mean: float = 0.0
    m2: float = 0.0  # for variance (Welford)

    def update_with_snapshot(self, snapshot: Snapshot):
        # update simple metrics from snapshot
        buys = [ad for ad in snapshot.ads if ad.side == 'buy']
        sells = [ad for ad in snapshot.ads if ad.side == 'sell']
        if buys:
            min_buy = min(ad.price for ad in buys)
            if self.top_buy_price is None or min_buy < self.top_buy_price:
                self.top_buy_price = min_buy
        if sells:
            max_sell = max(ad.price for ad in sells)
            if self.top_sell_price is None or max_sell > self.top_sell_price:
                self.top_sell_price = max_sell
        vol = sum(ad.quantity for ad in snapshot.ads)
        self.total_volume += vol
        # update Welford (per-snapshot mean)
        for ad in snapshot.ads:
            self.sample_count += 1
            delta = ad.price - self.mean
            self.mean += delta / self.sample_count
            delta2 = ad.price - self.mean
            self.m2 += delta * delta2

    def evict_snapshot(self, snapshot: Snapshot):
        # best-effort decremental; accurate full recalculation done in compaction
        vol = sum(ad.quantity for ad in snapshot.ads)
        self.total_volume = max(0.0, self.total_volume - vol)
        # decremental Welford is complex; mark for compaction if needed

    def variance(self) -> Optional[float]:
        if self.sample_count < 2:
            return None
        return self.m2 / (self.sample_count - 1)


class RamWindow:
    def __init__(self, window_seconds: int = None):
        self.window_seconds = window_seconds if window_seconds is not None else WINDOW_SECONDS
        self.snapshots: deque[Snapshot] = deque()
        self.pair_index: Dict[str, deque[Snapshot]] = {}
        self.merchant_index: Dict[str, deque[Tuple[datetime, Ad]]] = {}
        self.cache_metrics: Dict[str, MetricsCache] = {}
        self.lock = threading.RLock()
        self._stop_event = threading.Event()
        self.detectors_pool = concurrent.futures.ThreadPoolExecutor(max_workers=2)
        self._compaction_interval = 60
        self._aggregator_thread: Optional[threading.Thread] = None
        self.on_update_callbacks: List[Callable] = []

        # v3.1 Real Flow Rotation Buffers
        self.last_snapshots: Dict[str, Snapshot] = {}
        self.flow_history: Dict[str, deque] = {} # pair -> deque of (ts, side, pos_block, delta)

        # v3.7 Telemetría de Sistema (Manual de Agentes)
        self.performance_stats = {
            "total_scrapes": 0,
            "failed_scrapes": 0,
            "last_error": None,
            "start_time": datetime.now(timezone.utc).isoformat()
        }

    def append_snapshot(self, pair: str, ads: List[dict], timestamp: Optional[datetime] = None, **kwargs):
        """
        Ingesta un nuevo snapshot de anuncios y recalcula métricas de rotación.
        LÓGICA ECONÓMICA: La rapidez de ingesta define la resolución del modelo de microestructura.
        """
        # Track Performance
        self.performance_stats["total_scrapes"] += 1
        
        ts = timestamp or datetime.now(timezone.utc)
        ad_objs = []
        for a in ads:
            try:
                ad = Ad(
                    price=float(a.get('price')),
                    quantity=float(a.get('quantity', 0) or 0),
                    merchant=str(a.get('merchant_name') or a.get('nick') or 'unknown'),
                    side=str(a.get('side') or a.get('tradeType', '')).lower(),
                    min_limit=float(a.get('min_limit', a.get('min') or 0) or 0),
                    max_limit=float(a.get('max_limit', a.get('max') or 0) or 0),
                    payment_method=str(a.get('payment_method') or a.get('payMethods') or ''),
                    merchant_id=str(a.get('merchant_id', 'N/A')),
                    ad_id=str(a.get('ad_id', 'N/A'))
                )
                if ad.ad_id == "N/A":
                    logger.warning(f"⚠️ [FlowEngine] Ad sin ID recibido para {pair}. El tracker de flujo requiere advNo.")
                ad_objs.append(ad)
            except Exception:
                continue

        snap = Snapshot(timestamp=ts, pair=pair, exchange=kwargs.get('exchange', 'binance'), ads=ad_objs)

        with self.lock:
            self.snapshots.append(snap)
            self.pair_index.setdefault(pair, deque()).append(snap)
            for ad in ad_objs:
                self.merchant_index.setdefault(ad.merchant, deque()).append((ts, ad))
            # update metrics cache
            mc = self.cache_metrics.setdefault(pair, MetricsCache())
            mc.update_with_snapshot(snap)

            # v3.1 Real Flow Rotation Logic
            self._calculate_flow_rotation(pair, snap)
            self.last_snapshots[pair] = snap

            self._evict_old_locked()
            # run detectors in background to avoid blocking ingestion
            try:
                self.detectors_pool.submit(self._run_detectors, pair, ts, snap)
            except Exception:
                pass
            
            # v3.5 API Broadcast Callbacks
            for cb in self.on_update_callbacks:
                try:
                    # Async-Safety: If the callback is async (FastAPI), we need it to be handled accordingly.
                    # For simplicity, we assume these are bridge functions that queue the event.
                    cb(pair, snap)
                except Exception:
                    pass

    def _run_detectors(self, pair: str, ts: datetime, snap: Snapshot):
        # Run available detectors; each detector should be robust and use core.db.save_event
        try:
            if detect_volatility:
                try:
                    detect_volatility(self, pair)
                except Exception:
                    traceback.print_exc()
            if detect_liquidity:
                try:
                    detect_liquidity(self, pair)
                except Exception:
                    traceback.print_exc()
            if detect_merchant_activity:
                try:
                    # optionally pass the latest snapshot for merchant detector
                    detect_merchant_activity(self, pair, latest_snapshot=snap)
                except Exception:
                    traceback.print_exc()
            if detect_merchant_intel:
                try:
                    detect_merchant_intel(self, pair, snap)
                except Exception:
                    traceback.print_exc()
            
            # v3.0 Event-Driven Persistence
            process_ad_persistence(pair, snap)
            
            # v3.0 Liquidity Wall Observer (Anomalies)
            self._observe_liquidity_walls(pair, snap)
        except Exception:
            # defensive: do not let detector failures bubble up
            traceback.print_exc()

    def report_error(self, pair: str, error_msg: str):
        """Registra fallos en la ingesta para telemetría del sistema."""
        self.performance_stats["failed_scrapes"] += 1
        self.performance_stats["last_error"] = f"[{pair}] {error_msg}"
        logger.error(f"Worker Error: {error_msg}")

    def _observe_liquidity_walls(self, pair: str, snap: Snapshot):
        """
        Observador de muros de liquidez (v3.0). Detecta anuncios nuevos >3 desviaciones estándar.
        """
        try:
            from statistics import mean, stdev
            for side in ['buy', 'sell']:
                side_ads = [a.quantity for a in snap.ads if a.side == side]
                if len(side_ads) < 5: continue
                
                m = mean(side_ads)
                s = stdev(side_ads) if len(side_ads) > 1 else 0
                
                for ad in snap.ads:
                    if ad.side == side and ad.quantity > (m + 3 * s) and ad.quantity > 50000:
                        from core import db
                        # Log interno como evento de severidad media (2)
                        db.save_event_dedup(
                            event_type="ANOMALOUS_LIQUIDITY_WALL",
                            pair=pair,
                            timestamp=snap.timestamp.isoformat(),
                            details={
                                "merchant": ad.merchant,
                                "volume": ad.quantity,
                                "avg_volume": m,
                                "std_dev": s,
                                "price": ad.price
                            },
                            severity=2,
                            dedup_seconds=1800 # 30 min deduplicación
                        )
                        logger.info(f"Anomaly detected: Wall of {ad.quantity} by {ad.merchant} in {pair}")
        except Exception:
            pass

    def _calculate_flow_rotation(self, pair: str, current_snap: Snapshot):
        """
        Calcula el Flujo de Rotación de Liquidez comparando snapshots consecutivos.
        
        LÓGICA ECONÓMICA: 
        Diferencia entre 'Volumen Ejecutado' (Rotación Real) y 'Desplazamiento de Posición' (Price Edit).
        Si el anuncio reduce su volumen pero mantiene el precio estable, se asume EJECUCIÓN/CONSUMO.
        Si el precio cambia, cualquier delta se considera un 'Reposicionamiento Táctico' y se ignora para el flujo real,
        evitando inflar las métricas de rotación por movimientos de bots que persiguen la punta.
        """
        prev_snap = self.last_snapshots.get(pair)
        if not prev_snap:
            return

        # 1. Mapear anuncios actuales por ID para búsqueda O(1)
        current_ads_map = {ad.ad_id: ad for ad in current_snap.ads if ad.ad_id != "N/A"}
        merchants_in_market = {ad.merchant_id for ad in current_snap.ads}
        
        hist = self.flow_history.setdefault(pair, deque())
        ts = current_snap.timestamp
        
        # 2. Iterar sobre anuncios previos para encontrar deltas
        for i, prev_ad in enumerate(prev_snap.ads):
            if prev_ad.ad_id == "N/A": continue
            
            curr_ad = current_ads_map.get(prev_ad.ad_id)
            delta = 0.0
            pos_block = (i // 10) + 1 # Bloques: 1 (1-10), 2 (11-20)...
            
            if curr_ad:
                # Caso A: El anuncio sigue presente. 
                # Solo contamos como rotación si el precio se mantuvo estable (Price Edit Filter)
                # Un cambio de precio > 0.1% invalida el delta volumétrico como 'ejecución'
                price_stable = abs(curr_ad.price - prev_ad.price) / (prev_ad.price or 1) < 0.001
                if price_stable and curr_ad.quantity < prev_ad.quantity:
                    delta = prev_ad.quantity - curr_ad.quantity
                elif not price_stable:
                    # Registramos el evento de reposicionamiento si hay metadatos disponibles
                    current_snap.metadata['price_edits'] = current_snap.metadata.get('price_edits', 0) + 1
            else:
                # Caso B: El anuncio desapareció (Consumo total o desconexión)
                # Asumir FULLY_CONSUMED si el merchant sigue activo en el mercado en otra posición
                merchant_still_active = prev_ad.merchant_id in merchants_in_market
                if merchant_still_active:
                    delta = prev_ad.quantity
                elif prev_ad.quantity > 25000:
                    # SPOOFING DETECTION: Grande desaparece sin rastro (Capa 4.2)
                    # LÓGICA: Si desaparece un muro de >25k sin indicios de consumo, se marca como Spoofing/Ghost.
                    current_snap.metadata['spoofing_events'] = current_snap.metadata.get('spoofing_events', 0) + 1
            
            if delta > 0:
                # Segmentación de Ticket (v4.2)
                # Distingue entre Remesas (Retail) y Arbitraje Institucional
                ticket_type = 'RETAIL' if delta < 500 else 'INSTITUTIONAL' if delta > 5000 else 'MEDIUM'
                
                hist.append({
                    'ts': ts,
                    'side': prev_ad.side,
                    'pos_block': pos_block,
                    'delta': delta,
                    'price': prev_ad.price,
                    'ticket': ticket_type
                })
                # Update Net Rotation (Surplus)
                current_snap.metadata['delta_surplus'] = current_snap.metadata.get('delta_surplus', 0.0) + (delta if prev_ad.side == 'buy' else -delta)

        # 3. Poda de historial (mantener solo última hora)
        cutoff = ts - timedelta(hours=1)
        while hist and hist[0]['ts'] < cutoff:
            hist.popleft()

    def get_flow_rotation(self, pair: str) -> dict:
        """
        Genera el resumen de liquidez rotada en la última hora (v3.6).
        
        LÓGICA ECONÓMICA:
        Permite medir la 'Velocidad de Escape' de la moneda (flujo de salida vs entrada).
        El delta_surplus positivo indica una presión compradora real (consumo de anuncios SELL).
        """
        with self.lock:
            hist = list(self.flow_history.get(pair, []))
            latest_snap = self.last_snapshots.get(pair)
            
        if not hist or not latest_snap:
            return {"error": "Sin datos de flujo"}
            
        total_rotated = {'buy': 0.0, 'sell': 0.0}
        blocks = {'buy': defaultdict(float), 'sell': defaultdict(float)}
        tickets = {'buy': defaultdict(float), 'sell': defaultdict(float)} # Segmentación ticket
        
        for item in hist:
            side = item['side']
            total_rotated[side] += item['delta']
            blocks[side][item['pos_block']] += item['delta']
            tickets[side][item.get('ticket', 'MEDIUM')] += item['delta']
            
        # Delta Surplus Real: Suma neta de rotación (Buy - Sell) en la ventana actual
        delta_surplus = total_rotated['buy'] - total_rotated['sell']
            
        # Métricas de velocidad
        duration_sec = 3600 # 1 hora
        if hist:
            actual_duration = (hist[-1]['ts'] - hist[0]['ts']).total_seconds()
            if actual_duration > 60:
                duration_sec = actual_duration

        # Liquidez expuesta actual
        exposed = {'buy': sum(a.quantity for a in latest_snap.ads if a.side == 'buy'),
                   'sell': sum(a.quantity for a in latest_snap.ads if a.side == 'sell')}
        
        return {
            "pair": pair,
            "total_rotated": total_rotated,
            "blocks": blocks,
            "tickets": tickets,
            "spoofing_detected": latest_snap.metadata.get('spoofing_events', 0) > 0,
            "delta_surplus": round(delta_surplus, 2),
            "velocity_usdt_min": {side: total_rotated[side] / (duration_sec / 60) for side in ['buy', 'sell']}, # Velocidad USDT/min
            "ratio": {side: total_rotated[side] / (exposed[side] or 1) for side in ['buy', 'sell']},
            "duration_min": duration_sec / 60
        }

    def _evict_old_locked(self):
        cutoff = datetime.now(timezone.utc) - timedelta(seconds=self.window_seconds)
        while self.snapshots and self.snapshots[0].timestamp < cutoff:
            old = self.snapshots.popleft()
            # remove from pair_index
            dq = self.pair_index.get(old.pair)
            if dq:
                try:
                    if dq[0] is old:
                        dq.popleft()
                except Exception:
                    pass
            # prune merchant_index entries older than cutoff
            for merchant, mdq in list(self.merchant_index.items()):
                while mdq and mdq[0][0] < cutoff:
                    mdq.popleft()
                if not mdq:
                    self.merchant_index.pop(merchant, None)
            # update cache metrics
            mc = self.cache_metrics.get(old.pair)
            if mc:
                mc.evict_snapshot(old)

    def get_live_spread(self, pair: str) -> Optional[float]:
        with self.lock:
            mc = self.cache_metrics.get(pair)
            if not mc or mc.top_buy_price is None or mc.top_sell_price is None:
                return None
            return mc.top_sell_price - mc.top_buy_price

    def get_merchant_activity(self, merchant: str, seconds: int = 300) -> Dict[str, int]:
        cutoff = datetime.now(timezone.utc) - timedelta(seconds=seconds)
        with self.lock:
            dq = self.merchant_index.get(merchant, deque())
            count = 0
            buy = 0
            sell = 0
            for ts, ad in reversed(dq):
                if ts < cutoff:
                    break
                count += 1
                if ad.side == 'buy':
                    buy += 1
                elif ad.side == 'sell':
                    sell += 1
            return {'merchant': merchant, 'count': count, 'buy': buy, 'sell': sell}

    def get_liquidity(self, pair: str, min_price: Optional[float] = None, max_price: Optional[float] = None) -> Dict[str, float]:
        with self.lock:
            dq = self.pair_index.get(pair, deque())
            buy_vol = 0.0
            sell_vol = 0.0
            for snap in dq:
                for ad in snap.ads:
                    if min_price is not None and ad.price < min_price:
                        continue
                    if max_price is not None and ad.price > max_price:
                        continue
                    if ad.side == 'buy':
                        buy_vol += ad.quantity
                    elif ad.side == 'sell':
                        sell_vol += ad.quantity
            return {'pair': pair, 'buy_volume': buy_vol, 'sell_volume': sell_vol}

    def get_volatility(self, pair: str) -> Optional[float]:
        with self.lock:
            mc = self.cache_metrics.get(pair)
            if not mc:
                return None
            var = mc.variance()
            if var is None:
                return None
            import math

            return math.sqrt(var)

    def start_periodic_compaction(self):
        def run():
            while not self._stop_event.wait(self._compaction_interval):
                with self.lock:
                    # full recompute for caches to avoid drift
                    for pair in list(self.pair_index.keys()):
                        snaps = list(self.pair_index.get(pair, []))
                        mc = MetricsCache()
                        for s in snaps:
                            mc.update_with_snapshot(s)
                        self.cache_metrics[pair] = mc

        t = threading.Thread(target=run, daemon=True)
        t.start()
        self._aggregator_thread = t

    def stop(self):
        self._stop_event.set()
        if self._aggregator_thread:
            self._aggregator_thread.join(timeout=1)
        self.detectors_pool.shutdown(wait=False)


# simple module-level singleton for convenience
_GLOBAL_WINDOW: Optional[RamWindow] = None

def init_global(window_seconds: int = None) -> RamWindow:
    global _GLOBAL_WINDOW
    if _GLOBAL_WINDOW is None:
        _GLOBAL_WINDOW = RamWindow(window_seconds=window_seconds)
        _GLOBAL_WINDOW.start_periodic_compaction()
    return _GLOBAL_WINDOW


def get_global() -> RamWindow:
    global _GLOBAL_WINDOW
    if _GLOBAL_WINDOW is None:
        # lazy-init global window with default timeout
        return init_global()
    return _GLOBAL_WINDOW


def stop_global():
    global _GLOBAL_WINDOW
    if _GLOBAL_WINDOW is not None:
        try:
            _GLOBAL_WINDOW.stop()
        except Exception:
            pass
        _GLOBAL_WINDOW = None
