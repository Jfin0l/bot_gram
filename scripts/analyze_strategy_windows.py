#!/usr/bin/env python3
"""
Analizador histórico de ventanas horarias, rentabilidad por banco y oportunidades
de arbitraje/rebote sobre `p2p_data.db`.

Características clave de seguridad para VPS (< 1 GB RAM):
- Abre SQLite estrictamente en modo SOLO LECTURA (`uri=True`, `?mode=ro` + `PRAGMA query_only=ON`).
- Procesa en streaming por cursor (sin cargar tablas masivas completas en memoria).
- Soporta tanto pares compuestos (`BINANCE_USDT-COP`, `BYBIT_USDT-VES`) como legados (`USDT-COP`).
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import statistics
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

TZ_LATAM = timezone(timedelta(hours=-5))  # UTC-5 (Colombia / Perú / Ecuador)

DEFAULT_BINANCE_CYCLE_FEE = 0.32  # 0.16% maker x 2 lados
DEFAULT_BYBIT_CYCLE_FEE = 0.00    # 0.00% maker P2P


def _open_readonly(db_path: Path) -> sqlite3.Connection:
    """Abre SQLite estrictamente en modo solo lectura (`mode=ro`) con `uri=True`."""
    resolved = Path(db_path).resolve()
    if not resolved.exists():
        raise FileNotFoundError(f"Base de datos no encontrada: {resolved}")
    uri = f"{resolved.as_uri()}?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=30)
    try:
        conn.execute("PRAGMA query_only = ON")
    except Exception:
        pass
    return conn


def _parse_utc_to_latam(ts_str: str) -> Optional[datetime]:
    """Convierte un timestamp ISO UTC a datetime en UTC-5."""
    if not ts_str:
        return None
    s = str(ts_str).strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
    except ValueError:
        try:
            dt = datetime.strptime(s[:19], "%Y-%m-%d %H:%M:%S")
        except ValueError:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(TZ_LATAM)


def _pair_matches_fiats(pair: str, target_fiats: Iterable[str]) -> Optional[str]:
    """Devuelve el código fiat objetivo si `pair` corresponde a `USDT-<FIAT>` o `<EX>_USDT-<FIAT>`."""
    upper = (pair or "").upper()
    for fiat in target_fiats:
        if upper.endswith(f"USDT-{fiat}") or upper == fiat:
            return fiat
    return None


def _fee_for_pair(pair: str, binance_fee: float, bybit_fee: float) -> float:
    upper = (pair or "").upper()
    if upper.startswith("BYBIT_"):
        return bybit_fee
    return binance_fee


def _extract_ads_from_raw_json(raw_json: str, default_side: Optional[str] = None) -> List[Tuple[str, float, List[str]]]:
    """Extrae tuplas `(side, price, [payment_methods])` de un blob JSON de Binance/Bybit o simplificado."""
    if not raw_json:
        return []
    try:
        payload = json.loads(raw_json)
    except Exception:
        return []

    items: List[Any] = []
    if isinstance(payload, dict):
        if isinstance(payload.get("data"), list):
            items = payload["data"]
        elif isinstance(payload.get("result"), dict) and isinstance(payload["result"].get("items"), list):
            items = payload["result"]["items"]
        elif isinstance(payload.get("ads"), list):
            items = payload["ads"]
    elif isinstance(payload, list):
        items = payload

    out: List[Tuple[str, float, List[str]]] = []
    for it in items:
        if not isinstance(it, dict):
            continue
        # Formato crudo Binance: {"adv": {...}}
        if "adv" in it and isinstance(it["adv"], dict):
            adv = it["adv"]
            try:
                price = float(adv.get("price") or 0)
            except Exception:
                continue
            if price <= 0:
                continue
            side = str(adv.get("tradeType") or default_side or "").lower()
            methods = [
                str(m.get("tradeMethodName", "")).strip()
                for m in (adv.get("tradeMethods") or [])
                if isinstance(m, dict) and m.get("tradeMethodName")
            ]
            if side in ("buy", "sell") and methods:
                out.append((side, price, methods))
            continue

        # Formato simplificado interno o crudo Bybit
        try:
            price = float(it.get("price") or 0)
        except Exception:
            continue
        if price <= 0:
            continue
        raw_side = str(it.get("side") or default_side or "").lower()
        if raw_side == "1":
            side = "buy"
        elif raw_side == "0":
            side = "sell"
        else:
            side = raw_side
        if side not in ("buy", "sell"):
            continue

        methods: List[str] = []
        pm_field = it.get("payment_method") or it.get("payments")
        if isinstance(pm_field, str):
            methods = [p.strip() for p in pm_field.split(",") if p.strip() and p.strip() != "N/A"]
        elif isinstance(pm_field, list):
            for p in pm_field:
                if isinstance(p, dict) and p.get("paymentName"):
                    methods.append(str(p["paymentName"]).strip())
                elif p is not None and str(p).strip():
                    methods.append(str(p).strip())
        if methods:
            out.append((side, price, methods))
    return out


def analyze_database(
    db_path: Path,
    fiats: Optional[List[str]] = None,
    days: int = 30,
    binance_fee: float = DEFAULT_BINANCE_CYCLE_FEE,
    bybit_fee: float = DEFAULT_BYBIT_CYCLE_FEE,
    max_raw_rows: int = 2000,
    min_bank_samples: int = 3,
) -> Dict[str, Any]:
    """Ejecuta el análisis completo de solo lectura sobre `db_path` y retorna métricas estructuradas."""
    target_fiats = [f.upper() for f in (fiats or ["COP", "VES"])]
    resolved = Path(db_path).resolve()
    size_mb = resolved.stat().st_size / (1024 * 1024) if resolved.exists() else 0.0

    cutoff_iso: Optional[str] = None
    if days and days > 0:
        cutoff_iso = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()

    conn = _open_readonly(resolved)
    try:
        cur = conn.cursor()
        cur.execute("SELECT name FROM sqlite_master WHERE type='table'")
        tables = {row[0] for row in cur.fetchall()}

        # ------------------------------------------------------------------
        # 1) CARGAR SERIE DE SPREADS (streaming, sin cargar toda la BD)
        # Prioridad: spread_analysis -> aggregated_prices -> snapshots
        # ------------------------------------------------------------------
        # pair -> hour(0..23) -> list of (gross_spread, net_spread)
        hourly_data: Dict[str, Dict[int, List[Tuple[float, float]]]] = defaultdict(lambda: defaultdict(list))
        # pair -> date_str -> list of (hour, net_spread, price_ref)
        daily_data: Dict[str, Dict[str, List[Tuple[int, float, Optional[float]]]]] = defaultdict(lambda: defaultdict(list))
        source_used: Dict[str, str] = {}

        def _ingest_spread_rows(rows_iter: Iterable[Tuple[str, str, float, Optional[float]]], src_name: str) -> int:
            ingested = 0
            for pair, ts_str, gross_spread, price_ref in rows_iter:
                if gross_spread is None:
                    continue
                if _pair_matches_fiats(pair, target_fiats) is None:
                    continue
                dt_local = _parse_utc_to_latam(ts_str)
                if dt_local is None:
                    continue
                fee = _fee_for_pair(pair, binance_fee, bybit_fee)
                net_spread = float(gross_spread) - fee
                hourly_data[pair][dt_local.hour].append((float(gross_spread), net_spread))
                daily_data[pair][dt_local.strftime("%Y-%m-%d")].append(
                    (dt_local.hour, net_spread, float(price_ref) if price_ref else None)
                )
                source_used.setdefault(pair, src_name)
                ingested += 1
            return ingested

        total_spread_rows = 0
        if "spread_analysis" in tables:
            sql = "SELECT pair, timestamp, spread_pct, avg_cost FROM spread_analysis WHERE spread_pct IS NOT NULL"
            params: Tuple[Any, ...] = ()
            if cutoff_iso:
                sql += " AND timestamp >= ?"
                params = (cutoff_iso,)
            cur.execute(sql, params)
            total_spread_rows += _ingest_spread_rows(cur, "spread_analysis")

        if total_spread_rows == 0 and "aggregated_prices" in tables:
            sql = "SELECT pair, bucket_start, spread_pct, avg_price FROM aggregated_prices WHERE spread_pct IS NOT NULL"
            params = ()
            if cutoff_iso:
                sql += " AND bucket_start >= ?"
                params = (cutoff_iso,)
            cur.execute(sql, params)
            total_spread_rows += _ingest_spread_rows(cur, "aggregated_prices")

        if total_spread_rows == 0 and "snapshots" in tables:
            sql = "SELECT pair, timestamp_utc, spread_pct, avg_price_simple FROM snapshots WHERE spread_pct IS NOT NULL"
            params = ()
            if cutoff_iso:
                sql += " AND timestamp_utc >= ?"
                params = (cutoff_iso,)
            cur.execute(sql, params)
            total_spread_rows += _ingest_spread_rows(cur, "snapshots")

        # Construir heatmap horario + oportunidades >0.8% y >1.0% por par
        pairs_report: Dict[str, Any] = {}
        for pair in sorted(hourly_data.keys()):
            hours_map: Dict[int, Dict[str, Any]] = {}
            for hr in range(24):
                entries = hourly_data[pair].get(hr, [])
                if not entries:
                    continue
                gross_vals = [e[0] for e in entries]
                net_vals = [e[1] for e in entries]
                mean_gross = statistics.mean(gross_vals)
                mean_net = statistics.mean(net_vals)
                median_net = statistics.median(net_vals)
                std_net = statistics.pstdev(net_vals) if len(net_vals) > 1 else 0.0
                profitable_pct = (sum(1 for v in net_vals if v > 0) / len(net_vals)) * 100.0
                # Score de estabilidad: prima spread neto alto con baja dispersión
                stability_score = mean_net - (0.35 * std_net)
                hours_map[hr] = {
                    "hour_utc_minus_5": hr,
                    "samples": len(entries),
                    "avg_gross_pct": round(mean_gross, 4),
                    "avg_net_pct": round(mean_net, 4),
                    "median_net_pct": round(median_net, 4),
                    "std_net_pct": round(std_net, 4),
                    "profitable_pct": round(profitable_pct, 1),
                    "stability_score": round(stability_score, 4),
                }

            ranked_hours = sorted(
                hours_map.values(),
                key=lambda x: (x["stability_score"], x["avg_net_pct"]),
                reverse=True,
            )

            # Oportunidades (>0.8% y >1.0% neto) y rebote intradía
            active_days = len(daily_data[pair])
            opp_08_count = 0
            opp_10_count = 0
            opp_08_hours: Dict[int, int] = defaultdict(int)
            opp_10_hours: Dict[int, int] = defaultdict(int)
            intraday_swings: List[float] = []
            total_samples = 0

            for _day, day_entries in daily_data[pair].items():
                prices_day = []
                for hr, net_sp, p_ref in day_entries:
                    total_samples += 1
                    if net_sp >= 0.8:
                        opp_08_count += 1
                        opp_08_hours[hr] += 1
                    if net_sp >= 1.0:
                        opp_10_count += 1
                        opp_10_hours[hr] += 1
                    if p_ref and p_ref > 0:
                        prices_day.append(p_ref)
                if len(prices_day) >= 2:
                    lo, hi = min(prices_day), max(prices_day)
                    if lo > 0:
                        intraday_swings.append(((hi - lo) / lo) * 100.0)

            peak_hr_08 = max(opp_08_hours, key=opp_08_hours.get) if opp_08_hours else None
            peak_hr_10 = max(opp_10_hours, key=opp_10_hours.get) if opp_10_hours else None

            pairs_report[pair] = {
                "source_table": source_used.get(pair, "N/D"),
                "fee_pct": _fee_for_pair(pair, binance_fee, bybit_fee),
                "total_samples": total_samples,
                "active_days": active_days,
                "hourly": hours_map,
                "best_hours": ranked_hours[:3],
                "worst_hours": list(reversed(ranked_hours[-3:])) if ranked_hours else [],
                "opportunities": {
                    "gt_0_8_count": opp_08_count,
                    "gt_0_8_per_day": round(opp_08_count / active_days, 2) if active_days else 0.0,
                    "gt_0_8_pct": round((opp_08_count / total_samples) * 100.0, 2) if total_samples else 0.0,
                    "gt_0_8_peak_hour": peak_hr_08,
                    "gt_1_0_count": opp_10_count,
                    "gt_1_0_per_day": round(opp_10_count / active_days, 2) if active_days else 0.0,
                    "gt_1_0_pct": round((opp_10_count / total_samples) * 100.0, 2) if total_samples else 0.0,
                    "gt_1_0_peak_hour": peak_hr_10,
                    "avg_intraday_rebound_pct": round(statistics.mean(intraday_swings), 3) if intraday_swings else None,
                    "max_intraday_rebound_pct": round(max(intraday_swings), 3) if intraday_swings else None,
                },
            }

        # ------------------------------------------------------------------
        # 2) RANKING DE RENTABILIDAD POR MÉTODO DE PAGO / BANCO
        # Lee en streaming (acotado por max_raw_rows) desde raw_responses
        # ------------------------------------------------------------------
        # (pair_label, hour_bucket, bank) -> {"buy": [prices], "sell": [prices]}
        bank_buckets: Dict[Tuple[str, str, str], Dict[str, List[float]]] = defaultdict(
            lambda: {"buy": [], "sell": []}
        )
        raw_rows_scanned = 0

        if "raw_responses" in tables and max_raw_rows > 0:
            sql = (
                "SELECT timestamp_utc, exchange, fiat, trade_type, raw_json "
                "FROM raw_responses WHERE raw_json IS NOT NULL"
            )
            params = ()
            if cutoff_iso:
                sql += " AND timestamp_utc >= ?"
                params = (cutoff_iso,)
            sql += " ORDER BY id DESC LIMIT ?"
            params = (*params, max_raw_rows)
            cur.execute(sql, params)

            for ts_str, ex_name, fiat_code, trade_type, raw_json in cur:
                fiat_upper = (fiat_code or "").upper()
                if fiat_upper not in target_fiats:
                    continue
                dt_local = _parse_utc_to_latam(ts_str)
                if dt_local is None:
                    continue
                raw_rows_scanned += 1
                pair_label = f"{(ex_name or 'BINANCE').upper()}_USDT-{fiat_upper}"
                bucket = dt_local.strftime("%Y-%m-%d %H")
                default_side = (trade_type or "").lower()
                for side, price, methods in _extract_ads_from_raw_json(raw_json, default_side=default_side):
                    for bank in methods:
                        bank_buckets[(pair_label, bucket, bank)][side].append(price)

        # Agregar spreads por (pair_label, bank)
        bank_spreads: Dict[str, Dict[str, List[Tuple[float, float]]]] = defaultdict(lambda: defaultdict(list))
        for (pair_label, _bucket, bank), sides in bank_buckets.items():
            if not sides["buy"] or not sides["sell"]:
                continue
            # Mejor punta Top 3 promedio por banco en esa ventana horaria
            top_buy = statistics.mean(sorted(sides["buy"])[:3])
            top_sell = statistics.mean(sorted(sides["sell"], reverse=True)[:3])
            if top_sell <= 0:
                continue
            gross = ((top_buy - top_sell) / top_sell) * 100.0
            net = gross - _fee_for_pair(pair_label, binance_fee, bybit_fee)
            bank_spreads[pair_label][bank].append((gross, net))

        bank_ranking: Dict[str, List[Dict[str, Any]]] = {}
        for pair_label, banks_map in sorted(bank_spreads.items()):
            ranked_list = []
            for bank, sp_list in banks_map.items():
                if len(sp_list) < min_bank_samples:
                    continue
                gross_vals = [x[0] for x in sp_list]
                net_vals = [x[1] for x in sp_list]
                ranked_list.append(
                    {
                        "bank": bank,
                        "windows": len(sp_list),
                        "avg_gross_pct": round(statistics.mean(gross_vals), 3),
                        "avg_net_pct": round(statistics.mean(net_vals), 3),
                        "median_net_pct": round(statistics.median(net_vals), 3),
                        "profitable_pct": round((sum(1 for v in net_vals if v > 0) / len(net_vals)) * 100.0, 1),
                    }
                )
            ranked_list.sort(key=lambda x: (x["avg_net_pct"], x["windows"]), reverse=True)
            bank_ranking[pair_label] = ranked_list

        return {
            "db_path": str(resolved),
            "db_size_mb": round(size_mb, 2),
            "days": days,
            "fiats": target_fiats,
            "tables_found": sorted(tables),
            "total_spread_rows": total_spread_rows,
            "raw_rows_scanned": raw_rows_scanned,
            "pairs": pairs_report,
            "bank_ranking": bank_ranking,
        }
    finally:
        conn.close()


def _heat_bar(net_pct: float) -> str:
    if net_pct <= 0:
        return "·"
    blocks = min(16, max(1, int(round(net_pct * 8))))
    return "█" * blocks


def format_report(report: Dict[str, Any]) -> str:
    """Formatea el diccionario de análisis en un reporte legible para consola."""
    window_label = "Todo el historial" if report["days"] <= 0 else f"Últimos {report['days']} días"
    lines: List[str] = []
    lines.append("=" * 80)
    lines.append("  FASTMONEY P2P v5.0 — BACKTESTING HISTÓRICO Y PATRONES HORARIOS (UTC-5)")
    lines.append(
        f"  DB: {report['db_path']} ({report['db_size_mb']:.2f} MB) | "
        f"Ventana: {window_label} | "
        f"Fiats: {', '.join(report['fiats'])}"
    )
    lines.append("=" * 80)

    if not report["pairs"]:
        lines.append("\n⚠️ No se encontraron registros históricos de spread para los pares solicitados.")
        lines.append(f"   Tablas detectadas en la BD: {', '.join(report['tables_found']) or 'Ninguna'}")
    else:
        # 1) HEATMAP HORARIO UTC-5
        lines.append("\n[1] HEATMAP HORARIO (UTC-5 / AMÉRICA LATINA) — SPREAD BRUTO VS NETO")
        lines.append("-" * 80)
        for pair, pdata in report["pairs"].items():
            lines.append(
                f"\n  ▶ {pair} | Fuente: {pdata['source_table']} | Fee ciclo: {pdata['fee_pct']:.2f}% | "
                f"Muestras: {pdata['total_samples']} ({pdata['active_days']} días)"
            )
            lines.append("    Hora(UTC-5)  Muestras   Bruto%     Neto%   Mediana%   Desv%   %Rent  Mapa")
            for hr in range(24):
                row = pdata["hourly"].get(hr)
                if not row:
                    continue
                lines.append(
                    f"    {hr:02d}:00-{hr:02d}:59  {row['samples']:8d}  "
                    f"{row['avg_gross_pct']:+7.3f}%  {row['avg_net_pct']:+7.3f}%  "
                    f"{row['median_net_pct']:+8.3f}%  {row['std_net_pct']:5.2f}%  "
                    f"{row['profitable_pct']:5.1f}%  {_heat_bar(row['avg_net_pct'])}"
                )
            if pdata["best_hours"]:
                top_str = " | ".join(
                    f"{h['hour_utc_minus_5']:02d}:00 ({h['avg_net_pct']:+.2f}% neto, n={h['samples']})"
                    for h in pdata["best_hours"]
                )
                lines.append(f"    ✅ Mejores franjas : {top_str}")
            if pdata["worst_hours"]:
                low_str = " | ".join(
                    f"{h['hour_utc_minus_5']:02d}:00 ({h['avg_net_pct']:+.2f}% neto, n={h['samples']})"
                    for h in pdata["worst_hours"]
                )
                lines.append(f"    ⚠️ Peores franjas  : {low_str}")

        # 3) OPORTUNIDADES DE ARBITRAJE / REBOTE
        lines.append("\n[2] FRECUENCIA DE OPORTUNIDADES (>0.8% Y >1.0% NETO) Y REBOTE INTRADÍA")
        lines.append("-" * 80)
        for pair, pdata in report["pairs"].items():
            opp = pdata["opportunities"]
            pk08 = f"{opp['gt_0_8_peak_hour']:02d}:00 UTC-5" if opp["gt_0_8_peak_hour"] is not None else "N/D"
            pk10 = f"{opp['gt_1_0_peak_hour']:02d}:00 UTC-5" if opp["gt_1_0_peak_hour"] is not None else "N/D"
            rebound = (
                f"Prom={opp['avg_intraday_rebound_pct']:.2f}% / Max={opp['max_intraday_rebound_pct']:.2f}%"
                if opp["avg_intraday_rebound_pct"] is not None
                else "N/D"
            )
            lines.append(f"  ▶ {pair}:")
            lines.append(
                f"    • Spread Neto >= 0.8%: {opp['gt_0_8_count']:4d} eventos "
                f"({opp['gt_0_8_per_day']:.2f}/día | {opp['gt_0_8_pct']:.1f}% muestras | Pico: {pk08})"
            )
            lines.append(
                f"    • Spread Neto >= 1.0%: {opp['gt_1_0_count']:4d} eventos "
                f"({opp['gt_1_0_per_day']:.2f}/día | {opp['gt_1_0_pct']:.1f}% muestras | Pico: {pk10})"
            )
            lines.append(f"    • Rebote intradía    : {rebound}")

    # 2) RANKING DE BANCOS / MÉTODOS DE PAGO
    lines.append("\n[3] RANKING DE RENTABILIDAD POR MÉTODO DE PAGO / BANCO")
    lines.append("-" * 80)
    if not report["bank_ranking"]:
        lines.append(
            f"  ℹ️ Sin datos suficientes por banco (filas raw escaneadas: {report['raw_rows_scanned']}). "
            "Requiere registros en `raw_responses` con anuncios de compra y venta."
        )
    else:
        for pair_label, banks in report["bank_ranking"].items():
            lines.append(f"\n  ▶ {pair_label} (Top bancos con liquidez en ambos lados):")
            if not banks:
                lines.append("    Sin bancos que superen el mínimo de ventanas requeridas.")
                continue
            lines.append("    Banco / Método              Ventanas   Bruto%     Neto%   Mediana%   %Rent")
            for b in banks[:10]:
                lines.append(
                    f"    {b['bank'][:26]:26s}  {b['windows']:8d}  "
                    f"{b['avg_gross_pct']:+7.3f}%  {b['avg_net_pct']:+7.3f}%  "
                    f"{b['median_net_pct']:+8.3f}%  {b['profitable_pct']:5.1f}%"
                )

    lines.append("\n" + "=" * 80)
    return "\n".join(lines)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Análisis histórico en modo solo lectura de p2p_data.db (UTC-5)."
    )
    parser.add_argument(
        "--db",
        type=Path,
        default=ROOT_DIR / "data" / "p2p_data.db",
        help="Ruta a la base de datos SQLite (default: data/p2p_data.db).",
    )
    parser.add_argument(
        "--fiats",
        nargs="+",
        default=["COP", "VES"],
        help="Monedas fiat a analizar (default: COP VES).",
    )
    parser.add_argument(
        "--days",
        type=int,
        default=30,
        help="Ventana de días hacia atrás (0 = todo el historial; default: 30).",
    )
    parser.add_argument(
        "--binance-fee",
        type=float,
        default=DEFAULT_BINANCE_CYCLE_FEE,
        help="Comisión total de ciclo maker en Binance %% (default: 0.32).",
    )
    parser.add_argument(
        "--bybit-fee",
        type=float,
        default=DEFAULT_BYBIT_CYCLE_FEE,
        help="Comisión total de ciclo maker en Bybit %% (default: 0.00).",
    )
    parser.add_argument(
        "--max-raw-rows",
        type=int,
        default=2000,
        help="Límite de filas raw_responses a escanear para bancos (protege RAM en VPS; default: 2000).",
    )
    parser.add_argument(
        "--min-bank-samples",
        type=int,
        default=3,
        help="Mínimo de ventanas horarias por banco para figurar en el ranking (default: 3).",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    report = analyze_database(
        db_path=args.db,
        fiats=args.fiats,
        days=args.days,
        binance_fee=args.binance_fee,
        bybit_fee=args.bybit_fee,
        max_raw_rows=args.max_raw_rows,
        min_bank_samples=args.min_bank_samples,
    )
    print(format_report(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
