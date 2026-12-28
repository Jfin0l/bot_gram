"""
Telegram Bot entrypoint — Integración completa con nueva arquitectura DB.
Comandos: /TASA, /COP, /VES, /ARBITRAJE, /auto_on, /auto_off, /start
"""
import logging
import os
try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    # dotenv optional in test environments
    pass
try:
    from telegram import Update, Bot, InlineKeyboardButton, InlineKeyboardMarkup
    from telegram.ext import (
        ApplicationBuilder,
        CommandHandler,
        ContextTypes,
        MessageHandler,
        CallbackQueryHandler,
        filters,
    )
    from telegram.constants import ParseMode
    TELEGRAM_AVAILABLE = True
except Exception:
    TELEGRAM_AVAILABLE = False

from datetime import datetime
from core import pipeline, notifier, db, scheduler
from core.processor import ai_meta
import asyncio
from services.analytics.spread import handle_spread
from services.analytics.merchant import handle_merchant
from services.analytics.volatility import handle_volatility
from services.analytics.volume import handle_volume
from services.analytics.depth import handle_depth
from services.analytics.microstructure import handle_market
from services.analytics.usage import generate_cso_report
from core.app_config import CONFIG
from core.user_db import init_user_db, get_user_currency, set_user_currency
from services.users.manager import rate_limited
from services.users.autos import start_autos, stop_autos
from services.users.premium import cmd_donar, cmd_planes, handle_callback_premium

BOT_TOKEN = os.getenv("BOT_TOKEN")
CHAT_ID = os.getenv("CHAT_ID")
OWNER_ID = os.getenv("OWNER_ID")

if TELEGRAM_AVAILABLE and (not BOT_TOKEN or not CHAT_ID):
    raise ValueError("BOT_TOKEN y CHAT_ID requeridos en .env")

# Logger
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(name)s | %(levelname)s | %(message)s"
)
logger = logging.getLogger(__name__)

# Silenciar ruido DEBUG/INFO de librerías de red y polling para evitar crecimiento masivo de logs
for _noisy_logger in ("httpx", "httpcore", "telegram", "telegram.ext", "apscheduler"):
    logging.getLogger(_noisy_logger).setLevel(logging.WARNING)


from services.telegram.handlers.commands import *
# ==============================
# MAIN
# ==============================

async def start_autos(application):
    """Inicializa el programador de tareas automáticas y la alerta semanal CSO."""
    from services.users.autos import start_autos as start_user_autos
    await start_user_autos(application)
    
    # Job Semanal para el CSO (Domingos 23:59)
    from services.analytics.usage import generate_cso_report
    async def send_weekly_cso(context):
        report = generate_cso_report("resumen")
        try:
            await context.bot.send_message(chat_id=OWNER_ID, text=f"🏁 <b>CIERRE DE SEMANA ESTRATÉGICO</b>\n\n{report}", parse_mode=ParseMode.HTML)
        except Exception as e:
            logger.error(f"Error enviando reporte semanal CSO: {e}")

    from datetime import time
    # Ajustar tiempo a las 23:59 del domingo (day=6)
    application.job_queue.run_daily(send_weekly_cso, time=time(hour=23, minute=59), days=(6,))
    logger.info("Alerta semanal CSO programada para domingos 23:59.")

def main():
    """Inicia el bot Telegram. If telegram lib not available, block until stopped."""
    logger.info("Iniciando bot...")

    # Inicializa DBs
    db.init_db()
    init_user_db()
    if not TELEGRAM_AVAILABLE:
        logger.warning(
            "python-telegram-bot no disponible. Bot deshabilitado; manteniendo proceso para worker.")
        try:
            import time
            while True:
                time.sleep(60)
        except (KeyboardInterrupt, SystemExit):
            logger.info("Bot placeholder exiting")
        return

    # Ensure no webhook is set that would conflict with polling
    try:
        # delete_webhook is async in newer python-telegram-bot versions; run it safely
        try:
            asyncio.run(Bot(token=BOT_TOKEN).delete_webhook())
            logger.info("Deleted existing webhook (if any)")
        except Exception:
            # fallback to non-awaitable call if present
            try:
                Bot(token=BOT_TOKEN).delete_webhook()
                logger.info("Deleted existing webhook (sync fallback)")
            except Exception:
                logger.exception("Could not delete webhook (continuing)")
    except Exception:
        logger.exception("Could not delete webhook (continuing)")

    app = ApplicationBuilder().token(BOT_TOKEN).post_init(start_autos).build()

    async def _log_all_updates(update, context):
        try:
            logger.debug("Received update: %s", update)
        except Exception:
            logger.exception("Error logging update")

    # Registrar handlers
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("web", cmd_web))
    app.add_handler(CommandHandler("help", cmd_help))
    app.add_handler(CommandHandler("disclaimer", cmd_disclaimer))
    app.add_handler(CommandHandler("TASA", cmd_tasa))
    app.add_handler(CommandHandler("COP", cmd_cop))
    app.add_handler(CommandHandler("VES", cmd_ves))
    app.add_handler(CommandHandler("CLP", cmd_clp))
    app.add_handler(CommandHandler("ARS", cmd_ars))
    app.add_handler(CommandHandler("ARBITRAJE", cmd_arbitraje))
    app.add_handler(CommandHandler("spread", cmd_spread))
    app.add_handler(CommandHandler("merchant", cmd_merchant))
    app.add_handler(CommandHandler("volatilidad", cmd_volatilidad))
    app.add_handler(CommandHandler("volume", cmd_volume))
    app.add_handler(CommandHandler("depth", cmd_depth))
    app.add_handler(CommandHandler("market", cmd_market))
    app.add_handler(CommandHandler("ia", cmd_ia))
    app.add_handler(CommandHandler("auto", cmd_auto))
    app.add_handler(CommandHandler("my_autos", cmd_my_autos))
    app.add_handler(CommandHandler("stop_auto", cmd_stop_auto))
    app.add_handler(CommandHandler("auto_on", cmd_auto_on))
    app.add_handler(CommandHandler("auto_off", cmd_auto_off))
    app.add_handler(CommandHandler("BUCKETS", cmd_buckets))
    app.add_handler(CommandHandler("cso", cmd_cso))
    app.add_handler(CommandHandler("user", cmd_cso))
    app.add_handler(CommandHandler("announce", cmd_announce))
    app.add_handler(CommandHandler("ban", cmd_ban))
    app.add_handler(CommandHandler("unban", cmd_unban))
    app.add_handler(CommandHandler("tier", cmd_tier))
    app.add_handler(CommandHandler("exc", cmd_exc))
    app.add_handler(CommandHandler("purge_autos", cmd_purge_autos))
    app.add_handler(CommandHandler("config", cmd_config))
    app.add_handler(CommandHandler("moneda", cmd_config))
    app.add_handler(CommandHandler("donar", cmd_donar))
    app.add_handler(CommandHandler("planes", cmd_planes))

    app.add_handler(CallbackQueryHandler(cmd_config, pattern="^config_main$"))
    app.add_handler(CallbackQueryHandler(cb_cso_switch, pattern="^cso_"))
    app.add_handler(CallbackQueryHandler(cb_menu_router, pattern="^menu_"))
    app.add_handler(CallbackQueryHandler(cb_run_command, pattern="^run_"))
    app.add_handler(CallbackQueryHandler(cb_web_rotate, pattern="^web_rotate$"))
    app.add_handler(CallbackQueryHandler(handle_callback_premium, pattern="^(?:p|d)_"))
    app.add_handler(CallbackQueryHandler(cb_exchange, pattern="^ex_"))
    app.add_handler(CallbackQueryHandler(cb_currency, pattern="^curr_"))

    # Soporte para enlaces directos /stop_auto_<id> generados en /my_autos
    app.add_handler(MessageHandler(filters.Regex(r"^/stop_auto_\d+"), cmd_stop_auto))
    
    # Manejar botones de texto del teclado persistente
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_quick_menu))
    
    # Catch-all logger to help debugging when commands aren't triggering
    app.add_handler(MessageHandler(filters.ALL, _log_all_updates))

    logger.info("Bot iniciado. Escuchando comandos...")
    # Ensure an asyncio event loop is set for the main thread (fixes RuntimeError on some Python versions)
    try:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
    except Exception:
        pass
    app.run_polling()


if __name__ == "__main__":
    main()
