#!/usr/bin/env python3
"""
Auditoría en vivo del mercado P2P (Binance y Bybit) y calibración de estrategia.

Script CLI 100% independiente:
- No modifica data/p2p_data.db ni interfiere con run_worker.py.
- Usa los adaptadores reales del repositorio (exchanges/binance.py y exchanges/bybit.py)
  y los motores de cálculo de core/pipeline.py y services/analytics/microstructure.py.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import logging
import statistics
import sys
import tempfile
import time
import types
import urllib.error
import urllib.request
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

# Asegurar raíz del proyecto en sys.path y salida UTF-8 segura en Windows
ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass


def _ensure_optional_runtime_shims() -> None:
    """
    Si el entorno local no tiene `requests` o `numpy` instalados (p. ej. sin .venv del VPS),
    inyecta shims transparentes compatibles (usando httpx o urllib de la stdlib)
    para ejecutar sin cambios los adaptadores reales de exchanges/.
    """
    if "requests" not in sys.modules and importlib.util.find_spec("requests") is None:
        req_mod = types.ModuleType("requests")

        if importlib.util.find_spec("httpx") is not None:
            import httpx

            def _post(url: str, headers: Optional[dict] = None, json: Any = None, timeout: float = 10):
                return httpx.post(url, headers=headers, json=json, timeout=timeout)

            req_mod.post = _post
        else:
            class _UrllibResponse:
                def __init__(self, status_code: int, body: bytes):
                    self.status_code = status_code
                    self._body = body
                    self.text = body.decode("utf-8", errors="replace")

                def raise_for_status(self) -> None:
                    if self.status_code >= 400:
                        raise RuntimeError(f"HTTP {self.status_code}: {self.text[:200]}")

                def json(self) -> Any:
                    return json.loads(self.text)

            def _post(url: str, headers: Optional[dict] = None, json: Any = None, timeout: float = 10):
                payload_bytes = json_module.dumps(json).encode("utf-8") if json is not None else None
                req = urllib.request.Request(
                    url,
                    data=payload_bytes,
                    headers=headers or {},
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=timeout) as resp:
                    return _UrllibResponse(resp.status, resp.read())

            json_module = json
            req_mod.post = _post

        sys.modules["requests"] = req_mod

    if "numpy" not in sys.modules and importlib.util.find_spec("numpy") is None:
        np_mod = types.ModuleType("numpy")
        np_mod.mean = lambda vals: statistics.mean(vals) if vals else 0.0
        np_mod.median = lambda vals: statistics.median(vals) if vals else 0.0
        np_mod.std = lambda vals: statistics.pstdev(vals) if len(vals) > 1 else 0.0
        sys.modules["numpy"] = np_mod


_ensure_optional_runtime_shims()

from core import app_config, db, pipeline, ram_window  # noqa: E402
from exchanges.factory import ExchangeFactory  # noqa: E402
from services.analytics.microstructure import calculate_mpi  # noqa: E402


# Comisiones P2P reales de referencia (por cada pata del ciclo):
# - Binance P2P: Maker 0.16% (valor de referencia en core/pipeline.py), Taker 0.00%
# - Bybit P2P: Maker 0.00%, Taker 0.00% (promoción 0 fee estándar en P2P)
DEFAULT_FEES_PCT: Dict[str, Dict[str, float]] = {
    "binance": {"maker": 0.16, "taker": 0.00},
    "bybit": {"maker": 0.00, "taker": 0.00},
}


def compute_real_slippage(ads: List[Any], target_usdt: float) -> Tuple[Optional[float], float]:
    """Calcula slippage real (%) para ejecutar `target_usdt` sobre una lista de anuncios."""
    if not ads:
        return None, 0.0
    effective = sorted(ads, key=lambda a: a.price, reverse=(ads[0].side == "buy"))
    total_vol = 0.0
    total_cost = 0.0
    for ad in effective:
        if total_vol >= target_usdt:
            break
        qty = min(ad.quantity, target_usdt - total_vol)
        total_vol += qty
        total_cost += qty * ad.price
    if total_vol < target_usdt or total_vol == 0:
        return None, total_vol
    avg_price = total_cost / total_vol
    top1_price = effective[0].price
    slippage_pct = abs((avg_price / top1_price - 1.0) * 100.0) if top1_price else 0.0
    return avg_price, slippage_pct


def detect_walls_dual(buys: List[Any], sells: List[Any]) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Detecta muros usando tanto la regla de depth.py (>=25k o >=3x top10) como pulse.py (>mean+2.5*std)."""
    cfg = app_config.DETECTORS.get("depth", {})
    min_wall = cfg.get("wall_threshold_usdt", 25000.0)
    multiplier = cfg.get("wall_multiplier", 3.0)

    depth_walls: List[Dict[str, Any]] = []
    pulse_walls: List[Dict[str, Any]] = []

    for side_name, ads in (("buy", buys), ("sell", sells)):
        if not ads:
            continue
        top10_vols = [a.quantity for a in ads[:10]]
        avg_top10 = statistics.mean(top10_vols) if len(top10_vols) >= 5 else 1000.0
        for idx, ad in enumerate(ads[:50], start=1):
            if ad.quantity >= min_wall or ad.quantity >= (avg_top10 * multiplier):
                depth_walls.append(
                    {
                        "side": side_name,
                        "pos": idx,
                        "price": ad.price,
                        "volume": ad.quantity,
                        "merchant": ad.merchant,
                    }
                )

        vols = [a.quantity for a in ads]
        if len(vols) > 2:
            m = statistics.mean(vols)
            s = statistics.stdev(vols)
            for ad in ads:
                if ad.quantity > (m + 2.5 * s):
                    pulse_walls.append(
                        {
                            "side": side_name,
                            "price": ad.price,
                            "volume": ad.quantity,
                            "merchant": ad.merchant,
                        }
                    )

    depth_walls.sort(key=lambda x: x["volume"], reverse=True)
    pulse_walls.sort(key=lambda x: x["volume"], reverse=True)
    return depth_walls, pulse_walls


def analyze_api_health(
    exchange_name: str, fiat: str, asset: str, min_ads: int
) -> Dict[str, Any]:
    """Consulta el adaptador real y mide latencia, cobertura, anonimización y métodos de pago."""
    adapter = ExchangeFactory.get_exchange(exchange_name)
    t0 = time.perf_counter()
    error: Optional[str] = None
    buy_ads: List[Dict[str, Any]] = []
    sell_ads: List[Dict[str, Any]] = []
    try:
        buy_ads, sell_ads = adapter.get_ads(fiat=fiat, asset=asset, min_ads=min_ads)
    except Exception as exc:
        error = str(exc)
    elapsed_ms = (time.perf_counter() - t0) * 1000.0

    all_ads = buy_ads + sell_ads
    valid_ads = [a for a in all_ads if float(a.get("price") or 0) > 0]
    anonymized = [
        a
        for a in valid_ads
        if "***" in str(a.get("merchant_name", ""))
        or str(a.get("merchant_name", "")).strip() in ("", "N/A", "unknown")
    ]
    anon_pct = (len(anonymized) / len(valid_ads) * 100.0) if valid_ads else 0.0

    pm_counter: Counter[str] = Counter()
    for a in valid_ads:
        raw_pm = str(a.get("payment_method", "") or "")
        for token in [p.strip() for p in raw_pm.split(",") if p.strip() and p.strip() != "N/A"]:
            pm_counter[token] += 1

    numeric_pm_count = sum(cnt for pm, cnt in pm_counter.items() if pm.isdigit())
    total_pm_mentions = sum(pm_counter.values())

    return {
        "exchange": exchange_name.upper(),
        "fiat": fiat,
        "pair": f"{asset}-{fiat}",
        "compound_pair": f"{exchange_name.upper()}_{asset}-{fiat}",
        "elapsed_ms": elapsed_ms,
        "error": error,
        "buy_ads": buy_ads,
        "sell_ads": sell_ads,
        "valid_buy": len([a for a in buy_ads if float(a.get("price") or 0) > 0]),
        "valid_sell": len([a for a in sell_ads if float(a.get("price") or 0) > 0]),
        "valid_total": len(valid_ads),
        "anonymized_count": len(anonymized),
        "anonymized_pct": anon_pct,
        "top_payments": pm_counter.most_common(6),
        "payments_are_numeric_ids": (
            total_pm_mentions > 0 and (numeric_pm_count / total_pm_mentions) > 0.5
        ),
    }


def _fmt_price(val: Optional[float], fiat: str) -> str:
    if val is None:
        return "N/D"
    decimals = 2 if fiat in ("COP", "VES", "ARS") else 4
    return f"{val:,.{decimals}f}"


def _thermal_label(mpi_score: float) -> str:
    if mpi_score < 30:
        return "COLD (Lento/Estable)"
    if mpi_score <= 75:
        return "NORMAL (Dinámico/Saludable)"
    return "HOT (Guerra de Precios)"


def run_audit(
    fiats: List[str],
    exchanges: List[str],
    min_ads: int,
    capital_cop: float,
    capital_usdt: float,
) -> int:
    # Silenciar logs ruidosos de adaptadores para un reporte limpio en consola
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s | %(message)s")

    ts_now = datetime.now(timezone.utc)
    print("=" * 78)
    print("  FASTMONEY P2P v5.0 — AUDITORÍA DE DATOS EN VIVO Y CALIBRACIÓN")
    print(f"  UTC: {ts_now.strftime('%Y-%m-%d %H:%M:%S')} | Exchanges: {', '.join(e.upper() for e in exchanges)} | Fiats: {', '.join(fiats)}")
    print(f"  Aislamiento: BD temporal efímera (NO toca data/p2p_data.db ni run_worker.py)")
    print("=" * 78)

    with tempfile.TemporaryDirectory(prefix="bot_gram_audit_", ignore_cleanup_errors=True) as tmp_dir:
        tmp_db = Path(tmp_dir) / "audit_ephemeral.db"
        orig_db_path = db.DB_PATH
        orig_global_rw = ram_window._GLOBAL_WINDOW
        rw = ram_window.RamWindow(window_seconds=3600)
        # Evitar ejecución de detectores en segundo plano contra disco
        rw._run_detectors = lambda *a, **k: None  # type: ignore[method-assign]
        try:
            db.DB_PATH = tmp_db
            db._ensure_db()
            ram_window._GLOBAL_WINDOW = rw
            results: Dict[Tuple[str, str], Dict[str, Any]] = {}

            # -----------------------------------------------------------------
            # 1. SALUD DE APIS + INGESTA EN RAM AISLADA
            # -----------------------------------------------------------------
            print("\n[1] SALUD DE APIS (EN VIVO)")
            print("-" * 78)
            for fiat in fiats:
                for ex in exchanges:
                    info = analyze_api_health(ex, fiat, "USDT", min_ads)
                    results[(ex.lower(), fiat)] = info

                    combined = info["buy_ads"] + info["sell_ads"]
                    if combined:
                        rw.append_snapshot(
                            info["compound_pair"],
                            combined,
                            timestamp=datetime.now(timezone.utc),
                            exchange=ex.lower(),
                        )

                    status = "OK" if (not info["error"] and info["valid_total"] > 0) else f"ERROR ({info['error'] or '0 ads'})"
                    pm_str = ", ".join(f"{name}({cnt})" for name, cnt in info["top_payments"]) or "N/D"
                    print(
                        f"  • {info['compound_pair']:18s} | {status:4s} | {info['elapsed_ms']:7.1f} ms | "
                        f"Ads válidos: {info['valid_total']:3d} (Buy:{info['valid_buy']:3d} / Sell:{info['valid_sell']:3d}) | "
                        f"Anonimizados(***): {info['anonymized_count']:3d} ({info['anonymized_pct']:5.1f}%)"
                    )
                    pm_note = " [⚠️ IDs numéricos sin mapear]" if info["payments_are_numeric_ids"] else ""
                    print(f"    Métodos de pago Top: {pm_str}{pm_note}")

            # -----------------------------------------------------------------
            # 2. AUDITORÍA DE MÉTRICAS (MEDIANA PROFUNDA, SPREAD, MPI, MUROS)
            # -----------------------------------------------------------------
            print("\n[2] AUDITORÍA DE MÉTRICAS REALES")
            print("-" * 78)

            market_summary: Dict[Tuple[str, str], Dict[str, Any]] = {}

            for ex in exchanges:
                ex_upper = ex.upper()
                maker_fee = DEFAULT_FEES_PCT.get(ex.lower(), {"maker": 0.16})["maker"]
                taker_fee = DEFAULT_FEES_PCT.get(ex.lower(), {"taker": 0.0})["taker"]
                cycle_maker_fee = maker_fee * 2.0

                pipe_data = pipeline.build_data_from_ram(app_config.CONFIG, curr_ex=ex_upper) or {}

                for fiat in fiats:
                    comp_pair = f"{ex_upper}_USDT-{fiat}"
                    with rw.lock:
                        dq = rw.pair_index.get(comp_pair)
                        snap = dq[-1] if dq else None

                    if not snap or not snap.ads:
                        print(f"  • {comp_pair}: SIN DATOS PARA AUDITAR")
                        continue

                    # Convención del bot (services/analytics/spread.py):
                    # side='buy'  -> Tab Compra (usuario compra USDT; mejor = menor precio)
                    # side='sell' -> Tab Venta  (usuario vende USDT; mejor = mayor precio)
                    buys = sorted([a for a in snap.ads if a.side == "buy"], key=lambda a: a.price)
                    sells = sorted([a for a in snap.ads if a.side == "sell"], key=lambda a: a.price, reverse=True)

                    top1_buy = buys[0].price if buys else None
                    top1_sell = sells[0].price if sells else None
                    top5_buy = statistics.mean([a.price for a in buys[:5]]) if buys else None
                    top5_sell = statistics.mean([a.price for a in sells[:5]]) if sells else None

                    fiat_pipe = pipe_data.get(fiat, {})
                    deep_buy = fiat_pipe.get("promedio_buy_tasa")
                    deep_sell = fiat_pipe.get("promedio_sell_tasa")

                    # Spread bruto (%): ((P_compra - P_venta) / P_venta) * 100
                    spread_top1 = ((top1_buy - top1_sell) / top1_sell * 100.0) if (top1_buy and top1_sell) else None
                    spread_top5 = ((top5_buy - top5_sell) / top5_sell * 100.0) if (top5_buy and top5_sell) else None
                    spread_deep = ((deep_buy - deep_sell) / deep_sell * 100.0) if (deep_buy and deep_sell) else None

                    net_top1 = (spread_top1 - cycle_maker_fee) if spread_top1 is not None else None
                    net_top5 = (spread_top5 - cycle_maker_fee) if spread_top5 is not None else None
                    net_deep = (spread_deep - cycle_maker_fee) if spread_deep is not None else None

                    # MPI real del motor (calculate_mpi)
                    mpi_res = calculate_mpi(comp_pair)
                    factors = mpi_res.get("factors", {})
                    sc = factors.get("compression", 0.0)
                    rp = factors.get("refresh", 0.0)
                    li = factors.get("imbalance", 0.0)
                    vs = factors.get("depth", 0.0)
                    mpi_score = mpi_res.get("mpi", 0)
                    thermal = _thermal_label(mpi_score)

                    # Slippage real para $10,000 USDT en ambos lados (contraste vs Vs del motor)
                    _, slip_10k_buy_tab = compute_real_slippage(buys, 10000.0)
                    _, slip_10k_sell_tab = compute_real_slippage(sells, 10000.0)

                    # Muros
                    depth_walls, pulse_walls = detect_walls_dual(buys, sells)

                    # Diagnóstico de saturación / ceros en MPI
                    mpi_flags: List[str] = []
                    if sc == 0.0:
                        mpi_flags.append("Sc=0.0 (sin histórico 30d en DB)")
                    if rp == 0.0:
                        mpi_flags.append("Rp=0.0 (sin deltas en ad_lifecycle)")
                    if vs == 0.5:
                        mpi_flags.append("Vs=0.50 FIJO (ImportError silencioso en calculate_slippage)")
                    if li >= 0.95:
                        mpi_flags.append("Li saturado (~1.0)")

                    # Alerta si las puntas están invertidas respecto a convención Binance
                    side_warning = ""
                    if top1_buy and top1_sell and top1_buy < top1_sell and spread_top1 is not None and spread_top1 < -0.5:
                        side_warning = "  [⚠️ PUNTAS INVERTIDAS: revisar mapeo side='1'/'0' o cruce real]"

                    print(f"\n  ▶ {comp_pair}  (Comisión ref: Maker {maker_fee:.2f}%/lado = {cycle_maker_fee:.2f}% ciclo | Taker {taker_fee:.2f}%)")
                    print(
                        f"    Top 1          : Buy={_fmt_price(top1_buy, fiat)} | Sell={_fmt_price(top1_sell, fiat)} | "
                        f"Spread Bruto={f'{spread_top1:+.3f}%' if spread_top1 is not None else 'N/D'} | "
                        f"Neto Maker={f'{net_top1:+.3f}%' if net_top1 is not None else 'N/D'}{side_warning}"
                    )
                    print(
                        f"    Top 5 Promedio : Buy={_fmt_price(top5_buy, fiat)} | Sell={_fmt_price(top5_sell, fiat)} | "
                        f"Spread Bruto={f'{spread_top5:+.3f}%' if spread_top5 is not None else 'N/D'} | "
                        f"Neto Maker={f'{net_top5:+.3f}%' if net_top5 is not None else 'N/D'}"
                    )
                    print(
                        f"    Mediana Prof.  : Buy={_fmt_price(deep_buy, fiat)} | Sell={_fmt_price(deep_sell, fiat)} | "
                        f"Spread Bruto={f'{spread_deep:+.3f}%' if spread_deep is not None else 'N/D'} | "
                        f"Neto Maker={f'{net_deep:+.3f}%' if net_deep is not None else 'N/D'} (pos 40-60)"
                    )
                    print(
                        f"    MPI Score      : {mpi_score}/100 | Fase: {mpi_res.get('state', 'N/D')} | Térmico: {thermal}"
                    )
                    print(
                        f"    Pilares MPI    : Sc={sc:.3f} (35%) | Rp={rp:.3f} (25%) | Li={li:.3f} (20%) | Vs={vs:.3f} (20%)"
                    )
                    if mpi_flags:
                        print(f"    Diagnóstico MPI: {' ; '.join(mpi_flags)}")
                    print(
                        f"    Slippage $10k  : Tab Compra={slip_10k_buy_tab:.3f}% | Tab Venta={slip_10k_sell_tab:.3f}%"
                    )
                    if depth_walls:
                        w_preview = "; ".join(
                            f"[{w['side'].upper()} #{w['pos']} {w['volume']:,.0f} USDT @ {_fmt_price(w['price'], fiat)} '{w['merchant']}']"
                            for w in depth_walls[:3]
                        )
                        print(f"    Muros (depth)  : {len(depth_walls)} detectados | Top: {w_preview}")
                    else:
                        print("    Muros (depth)  : 0 detectados en Top 50")
                    print(f"    Muros (pulse)  : {len(pulse_walls)} anomalías (>media+2.5σ)")

                    market_summary[(ex.lower(), fiat)] = {
                        "top1_buy": top1_buy,
                        "top1_sell": top1_sell,
                        "top5_buy": top5_buy,
                        "top5_sell": top5_sell,
                        "deep_buy": deep_buy,
                        "deep_sell": deep_sell,
                        "spread_top1": spread_top1,
                        "spread_top5": spread_top5,
                        "spread_deep": spread_deep,
                        "net_top1": net_top1,
                        "net_top5": net_top5,
                        "net_deep": net_deep,
                        "maker_fee": maker_fee,
                        "taker_fee": taker_fee,
                    }

            # -----------------------------------------------------------------
            # 3. SIMULACIÓN DE VIABILIDAD (CICLO MAKER + ARBITRAJE CRUZADO)
            # -----------------------------------------------------------------
            print("\n[3] SIMULACIÓN DE VIABILIDAD Y ARBITRAJE CRUZADO")
            print("-" * 78)

            print(f"  A) Ciclo Maker (Merchant compra en Tab Venta y vende en Tab Compra):")
            for fiat in fiats:
                for ex in exchanges:
                    ms = market_summary.get((ex.lower(), fiat))
                    if not ms or ms["net_top5"] is None or not ms["top5_sell"]:
                        continue
                    cycle_fee = ms["maker_fee"] * 2.0
                    # Usando Top 5 promedio como referencia realista ejecutable (no solo Top 1 promo)
                    net_pct = ms["net_top5"]
                    profit_usdt = capital_usdt * (net_pct / 100.0)
                    verdict = "✅ VIABLE" if net_pct > 0 else "❌ PÉRDIDA"
                    extra = ""
                    if fiat == "COP":
                        profit_cop = capital_cop * (net_pct / 100.0)
                        extra = f" | Con {capital_cop:,.0f} COP: {profit_cop:+,.0f} COP"
                    print(
                        f"    • {ex.upper():7s} USDT-{fiat}: Bruto Top5={ms['spread_top5']:+.3f}% - Fee={cycle_fee:.2f}% "
                        f"=> Neto={net_pct:+.3f}% | Con {capital_usdt:.0f} USDT: {profit_usdt:+.2f} USDT{extra} [{verdict}]"
                    )

            print(f"\n  B) Arbitraje Cruzado Binance ↔ Bybit (Taker en ambos exchanges, ref. Top 1 y Top 5):")
            if "binance" in [e.lower() for e in exchanges] and "bybit" in [e.lower() for e in exchanges]:
                for fiat in fiats:
                    b = market_summary.get(("binance", fiat))
                    y = market_summary.get(("bybit", fiat))
                    if not b or not y:
                        print(f"    • USDT-{fiat}: Faltan datos de alguno de los exchanges.")
                        continue

                    # En P2P, un usuario Taker compra USDT al precio del Tab Compra (buy)
                    # y vende USDT al precio del Tab Venta (sell).
                    taker_total_fee = b["taker_fee"] + y["taker_fee"]

                    for label, b_buy, b_sell, y_buy, y_sell in (
                        ("Top 1", b["top1_buy"], b["top1_sell"], y["top1_buy"], y["top1_sell"]),
                        ("Top 5", b["top5_buy"], b["top5_sell"], y["top5_buy"], y["top5_sell"]),
                    ):
                        if not all([b_buy, b_sell, y_buy, y_sell]):
                            continue
                        # Ruta 1: Comprar en Binance (b_buy) -> Vender en Bybit (y_sell)
                        r1_gross = ((y_sell - b_buy) / b_buy) * 100.0
                        r1_net = r1_gross - taker_total_fee
                        # Ruta 2: Comprar en Bybit (y_buy) -> Vender en Binance (b_sell)
                        r2_gross = ((b_sell - y_buy) / y_buy) * 100.0
                        r2_net = r2_gross - taker_total_fee

                        r1_usdt = capital_usdt * (r1_net / 100.0)
                        r2_usdt = capital_usdt * (r2_net / 100.0)
                        r1_verdict = "✅ OPORTUNIDAD" if r1_net > 0 else "❌ SIN ARBITRAJE"
                        r2_verdict = "✅ OPORTUNIDAD" if r2_net > 0 else "❌ SIN ARBITRAJE"

                        print(
                            f"    • USDT-{fiat} [{label}] Binance→Bybit: Buy@{_fmt_price(b_buy, fiat)} → Sell@{_fmt_price(y_sell, fiat)} | "
                            f"Neto={r1_net:+.3f}% ({r1_usdt:+.2f} USDT / {capital_usdt:.0f}) [{r1_verdict}]"
                        )
                        print(
                            f"    • USDT-{fiat} [{label}] Bybit→Binance: Buy@{_fmt_price(y_buy, fiat)} → Sell@{_fmt_price(b_sell, fiat)} | "
                            f"Neto={r2_net:+.3f}% ({r2_usdt:+.2f} USDT / {capital_usdt:.0f}) [{r2_verdict}]"
                        )

            print("\n" + "=" * 78)
            return 0
        finally:
            ram_window._GLOBAL_WINDOW = orig_global_rw
            rw.detectors_pool.shutdown(wait=True)
            conn = getattr(db._local_db_state, "conn", None)
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
                db._local_db_state.conn = None
                db._local_db_state.db_path = None
            db.DB_PATH = orig_db_path


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Auditoría en vivo de Binance P2P y Bybit P2P (aislada de data/p2p_data.db)."
    )
    parser.add_argument(
        "--fiats",
        nargs="+",
        default=["COP", "VES"],
        help="Monedas fiat a auditar (default: COP VES).",
    )
    parser.add_argument(
        "--exchanges",
        nargs="+",
        default=["binance", "bybit"],
        help="Exchanges a consultar (default: binance bybit).",
    )
    parser.add_argument(
        "--min-ads",
        type=int,
        default=100,
        help="Cantidad objetivo de anuncios por lado (default: 100).",
    )
    parser.add_argument(
        "--capital-cop",
        type=float,
        default=2_000_000.0,
        help="Capital de ejemplo en COP para simulación (default: 2000000).",
    )
    parser.add_argument(
        "--capital-usdt",
        type=float,
        default=100.0,
        help="Capital de ejemplo en USDT para simulación (default: 100).",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    raise SystemExit(
        run_audit(
            fiats=[f.upper() for f in args.fiats],
            exchanges=[e.lower() for e in args.exchanges],
            min_ads=args.min_ads,
            capital_cop=args.capital_cop,
            capital_usdt=args.capital_usdt,
        )
    )
