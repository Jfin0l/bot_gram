from datetime import datetime, timezone, timedelta
from typing import List, Optional

from core.ram_window import get_global
from core import pipeline
from core.processor import format_num, ai_meta


def _get_volatility_history(pair: str, hours: int = 6) -> List[dict]:
    """Obtiene historial de volatilidad por hora."""
    rw = get_global()
    if not rw:
        return []

    cutoff = datetime.now(timezone.utc) - timedelta(hours=hours)
    history = []

    with rw.lock:
        dq = rw.pair_index.get(pair, [])
        hourly_buckets = {}

        for snap in reversed(dq):
            if snap.timestamp < cutoff:
                break

            hour_key = snap.timestamp.strftime("%H:00")
            if hour_key not in hourly_buckets:
                hourly_buckets[hour_key] = []

            # Calcular spread promedio del snapshot como proxy de volatilidad
            buys = sorted([ad for ad in snap.ads if ad.side ==
                          'buy'], key=lambda x: x.price)
            sells = sorted([ad for ad in snap.ads if ad.side ==
                           'sell'], key=lambda x: x.price, reverse=True)

            if buys and sells:
                spreads = []
                for i in range(min(10, len(buys), len(sells))):  # primeras 10
                    if sells[i].price > 0:
                        sp = ((buys[i].price - sells[i].price) /
                              sells[i].price) * 100
                        spreads.append(sp)
                if spreads:
                    hourly_buckets[hour_key].append(np.mean(spreads))

        # Promediar por hora
        for hour, values in hourly_buckets.items():
            if values:
                history.append({
                    'hour': hour,
                    'volatility': np.mean(values),
                    'samples': len(values)
                })

    return sorted(history, key=lambda x: x['hour'])


import numpy as np

def _interpret_volatility(coef_var: float) -> dict:
    """Interpreta el coeficiente de variación con precisión académica y Estado Térmico."""
    if coef_var is None:
        coef_var = 0.0

    # Estado Térmico Estandarizado (Cold/Normal/Hot)
    if coef_var < 0.8:
        return {
            'level': 'BAJA',
            'emoji': '❄️',
            'thermal': 'COLD (Frío/Estático)',
            'desc': 'Precios en fase de acumulación o nulo movimiento.',
            'status': 'Consolidación Estructural'
        }
    elif coef_var < 2.0:
        return {
            'level': 'MODERADA',
            'emoji': '⚖️',
            'thermal': 'NORMAL (Equilibrado)',
            'desc': 'Movimientos orgánicos dentro de rangos previstos.',
            'status': 'Mercado Saludable'
        }
    elif coef_var < 4.0:
        return {
            'level': 'ALTA',
            'emoji': '🔥',
            'thermal': 'HOT (Caliente/Volátil)',
            'desc': 'Fuerte presión competitiva y dispersión de precios.',
            'status': 'Guerra de Precios'
        }
    else:
        return {
            'level': 'EXTREMA',
            'emoji': '⚡',
            'thermal': 'DANGER (Inestable)',
            'desc': 'Desviación estadística fuera de parámetros normales.',
            'status': 'Incertidumbre Algorítmica'
        }


def handle_volatility(args: List[str], pair: str = 'USDT-COP', user_id: str = None) -> str:
    """Procesa /volatilidad con formato amigable."""

    fiat = pair.split('-')[1] if '-' in pair else 'COP'

    # Obtener datos actuales
    data = pipeline.build_data_from_ram({
        'monedas': {fiat: {}},
        'ponderacion_volumen': True
    })

    if not data or fiat not in data:
        return f"⚠️ No hay datos suficientes para {pair}"

    # Extraer coeficiente de variación
    info_key = f"{fiat.lower()}_buy"
    coef_var = data.get('analisis', {}).get(info_key, {}).get('coef_var', 0)

    # Obtener histórico
    history = _get_volatility_history(pair, hours=6)

    # Calcular variación en la moneda
    precio_actual = data[fiat].get('promedio_buy_tasa', 0)

    if not precio_actual or coef_var is None:
        return f"⚠️ Datos insuficientes en base de datos para realizar el cálculo de volatilidad para {pair}."

    variacion_valor = precio_actual * (coef_var / 100)  # Aproximación

    # Interpretar volatilidad
    interp = _interpret_volatility(coef_var)

    # Construir mensaje
    lines = [
        f"📊 <b>ANÁLISIS DE VOLATILIDAD</b> ({pair})",
        "",
        f"🌡️ <b>ESTADO TÉRMICO: {interp['thermal']}</b>",
        f"• Nivel: <b>{interp['emoji']} {interp['level']}</b>",
        f"• Coeficiente (CV): {coef_var:.2f}",
        f"• Variación precio: ± {variacion_valor:.0f} {fiat} p/h.",
        f"• Confianza Estadística: {max(0, 100 - coef_var*10):.0f}%",
        "",
        f"📈 <b>Tendencia últimas 6h:</b>"
    ]

    if not history:
        lines.append("⚠️ *Recolectando datos históricos en memoria...*")
    else:
        # Agregar gráfico de barras textual
        for h in history[-6:]:  # últimas 6 horas
            bars = int(h['volatility'] * 5)  # Escalar para visualización
            bar_str = "▰" * min(bars, 20) + "▱" * max(0, 20 - min(bars, 20))

            # Color según nivel
            level_info = _interpret_volatility(h['volatility'])
            lines.append(
                f"{level_info['emoji']} {h['hour']} {bar_str} {h['volatility']:.1f} ({level_info['level'].lower()})")

    # Descripción técnica
    lines.extend([
        "",
        f"📊 <b>Estado del Mercado:</b>",
        f"<i>{interp['status']}</i>",
        "",
        f"📚 <b>Definición:</b>",
        f"Mide la dispersión estadística de los precios. {interp['desc']}",
        "",
        f"🔍 <i>Consulte <code>/help</code> para más métricas.</i>"
    ])

    meta = {
        "type": "volatility_analysis",
        "pair": pair,
        "coef_var": coef_var,
        "level": interp['level'],
        "confidence": max(0, 100 - coef_var*10)
    }

    return "\n".join(lines) + ai_meta(meta, user_id)
