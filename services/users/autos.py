import logging
import re
from statistics import mean
from typing import Optional, Tuple, List
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from core import user_db, app_config, pipeline, notifier
from services.analytics.spread import handle_spread, _get_latest_snapshot, ordered_lists, spread_from_pair
from services.analytics.volume import handle_volume
from services.analytics.depth import handle_depth
from services.analytics.volatility import handle_volatility
from services.analytics.merchant import handle_merchant
from telegram.constants import ParseMode

logger = logging.getLogger(__name__)


def _handle_tasa_auto(args: List[str], pair: str, user_id: str = None) -> str:
    """Wrapper compatible para ejecutar /TASA desde automatizaciones periódicas."""
    ex = pair.split("_")[0].upper() if "_" in pair else "BINANCE"
    if args and args[0].upper() in ("BINANCE", "BYBIT"):
        ex = args[0].upper()
    data = pipeline.build_data_from_ram(app_config.CONFIG, curr_ex=ex)
    if not data or not data.get("tasas_remesas"):
        return "⚠️ Sin datos disponibles para calcular /TASA."
    return notifier.format_tasa(data)


# Mapeo de comandos a funciones de análisis
HANDLERS = {
    "tasa": _handle_tasa_auto,
    "spread": handle_spread,
    "volume": handle_volume,
    "depth": handle_depth,
    "volatilidad": handle_volatility,
    "merchant": handle_merchant,
}

_SCHEDULER = AsyncIOScheduler()

_CONDITIONAL_RE = re.compile(r"^\s*(?:(?P<prefix>.*?)\s+)?(?:>\s*(?P<val>[0-9]+(?:\.[0-9]+)?)%?)(?:\s+(?P<suffix>.*))?\s*$")


def parse_conditional_spread(options: Optional[str]) -> Tuple[Optional[float], List[str]]:
    """Detecta si las opciones de `/auto spread` definen una alerta condicional `> <umbral>`."""
    if not options or ">" not in options:
        return None, (options.split() if options else [])

    m = _CONDITIONAL_RE.match(options)
    if not m:
        return None, options.split()

    try:
        threshold = float(m.group("val"))
    except (TypeError, ValueError):
        return None, options.split()

    extra: List[str] = []
    if m.group("prefix"):
        extra.extend(m.group("prefix").split())
    if m.group("suffix"):
        extra.extend(m.group("suffix").split())
    return threshold, extra


def _resolve_pair_and_args(user_id: str, tokens: List[str]) -> Tuple[str, str, List[str]]:
    """Resuelve exchange, par compuesto (`EXCHANGE_USDT-FIAT`) y argumentos restantes."""
    user_currency = (user_db.get_user_currency(user_id) or "COP").upper()
    user_exchange = (user_db.get_user_exchange(user_id) or "binance").upper()

    supported_fiats = tuple(app_config.CONFIG.get("monedas", {}).keys()) or ("COP", "VES", "ARS", "CLP")

    remaining: List[str] = []
    for tok in tokens:
        up = tok.upper()
        if up in ("BINANCE", "BYBIT"):
            user_exchange = up
        elif up in supported_fiats:
            user_currency = up
        elif "-" in up and len(up.split("-")) == 2 and up.split("-")[1] in supported_fiats:
            if "_" in up:
                ex_part, pair_part = up.split("_", 1)
                user_exchange = ex_part
                user_currency = pair_part.split("-")[1]
            else:
                user_currency = up.split("-")[1]
        else:
            remaining.append(tok)

    return user_exchange, f"{user_exchange}_USDT-{user_currency}", remaining


def evaluate_net_spread(pair: str, user_id: str, exchange: str = "binance", top_n: int = 5) -> Optional[dict]:
    """Calcula el spread bruto Top-N y el spread neto tras comisiones/costos configurados."""
    snap = _get_latest_snapshot(pair)
    if not snap or not snap.ads:
        return None

    buys, sells = ordered_lists(snap)
    if not buys or not sells:
        return None

    n = min(top_n, len(buys), len(sells))
    spreads = []
    vols = []
    for i in range(n):
        sp = spread_from_pair(buys[i], sells[i])
        if sp is not None:
            spreads.append(sp)
            vols.append(buys[i].quantity + sells[i].quantity)

    if not spreads:
        return None

    gross_spread = mean(spreads)
    user_cost = user_db.get_user_operational_cost(user_id)
    effective_cost, cost_source = app_config.resolve_effective_cost_pct(user_cost, exchange=exchange)
    net_spread = gross_spread - effective_cost

    return {
        "pair": pair,
        "exchange": exchange.upper(),
        "gross_spread": gross_spread,
        "effective_cost": effective_cost,
        "cost_source": cost_source,
        "net_spread": net_spread,
        "avg_volume": mean(vols) if vols else 0.0,
        "positions": n,
    }


async def _run_scheduled_job(bot, user_id, command, options, task_id) -> bool:
    """
    Ejecuta el comando analítico o alerta condicional y envía el resultado al usuario.
    Retorna True si envió notificación, False si se omitió (ej. condición no cumplida).
    """
    try:
        handler = HANDLERS.get(command)
        if not handler:
            logger.error(f"Handler no encontrado para comando: {command}")
            return False

        # Alerta condicional de rentabilidad neta (/auto spread > 0.9 15)
        if command == "spread":
            threshold, extra_tokens = parse_conditional_spread(options)
            if threshold is not None:
                user_ex, compound_pair, _ = _resolve_pair_and_args(user_id, extra_tokens)
                metrics = evaluate_net_spread(compound_pair, user_id=str(user_id), exchange=user_ex.lower())
                if not metrics:
                    logger.debug(f"Auto condicional #{task_id}: sin snapshot activo para {compound_pair}")
                    return False

                if metrics["net_spread"] <= threshold:
                    logger.debug(
                        f"Auto condicional #{task_id} omitida: net={metrics['net_spread']:.2f}% <= umbral={threshold:.2f}%"
                    )
                    return False

                alert_text = (
                    f"🚨 <b>ALERTA INTELIGENTE DE SPREAD NETO</b> (#{task_id})\n"
                    f"• Mercado: <b>{metrics['pair']}</b>\n"
                    f"• Spread Bruto (Top {metrics['positions']}): <b>{metrics['gross_spread']:.2f}%</b>\n"
                    f"• Costo / Comisiones: <b>{metrics['effective_cost']:.2f}%</b> "
                    f"<i>({metrics['cost_source']})</i>\n"
                    f"• <b>Spread Neto: {metrics['net_spread']:.2f}%</b> ✅ "
                    f"(Umbral: &gt; {threshold:.2f}%)\n"
                    f"• Liquidez promedio visible: <b>{metrics['avg_volume']:,.0f} USDT</b>"
                )
                await bot.send_message(
                    chat_id=user_id,
                    text=alert_text,
                    parse_mode=ParseMode.HTML,
                )
                user_db.update_task_last_run(task_id)
                return True

        # Modo periódico estándar (100% compatible)
        tokens = options.split() if options else []
        _, compound_pair, args = _resolve_pair_and_args(user_id, tokens)

        try:
            result_text = handler(args, compound_pair, user_id=str(user_id))
        except TypeError:
            result_text = handler(args, compound_pair)

        await bot.send_message(
            chat_id=user_id,
            text=f"🕒 <b>EJECUCIÓN AUTOMÁTICA</b>\n{result_text}",
            parse_mode=ParseMode.HTML,
        )

        user_db.update_task_last_run(task_id)
        return True

    except Exception as e:
        logger.exception(f"Error ejecutando tarea automática {task_id} para {user_id}: {e}")
        return False


async def start_autos(application):
    """Inicia el planificador y carga las tareas existentes."""
    bot = application.bot
    if not _SCHEDULER.running:
        _SCHEDULER.start()
        logger.info("AsyncIOScheduler para automatizaciones iniciado.")

    tasks = user_db.get_all_active_tasks()
    for t in tasks:
        add_auto_job(bot, t)

    logger.info(f"Se cargaron {len(tasks)} automatizaciones desde la DB.")


def add_auto_job(bot, task_dict):
    """Añade una tarea al planificador en memoria."""
    job_id = f"auto_{task_dict['id']}"

    if _SCHEDULER.get_job(job_id):
        _SCHEDULER.remove_job(job_id)

    _SCHEDULER.add_job(
        _run_scheduled_job,
        "interval",
        minutes=task_dict["interval_minutes"],
        args=[bot, task_dict["user_id"], task_dict["command"], task_dict["options"], task_dict["id"]],
        id=job_id,
        replace_existing=True,
    )


def remove_auto_job(task_id):
    """Quita una tarea del planificador."""
    job_id = f"auto_{task_id}"
    if _SCHEDULER.get_job(job_id):
        _SCHEDULER.remove_job(job_id)
        return True
    return False


def stop_autos():
    """Detiene el planificador."""
    if _SCHEDULER.running:
        _SCHEDULER.shutdown()
