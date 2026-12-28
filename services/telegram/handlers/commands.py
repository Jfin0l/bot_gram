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
from core.user_db import init_user_db, get_user_currency, set_user_currency, get_user_exchange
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


# ==============================
# HANDLERS
# ==============================

async def cmd_start(update, context):
    """Comando /start — Menú Principal Interactivo de la Terminal v5.0."""
    texto = (
        "👋 <b>BIENVENIDO A FASTMONEY TERMINAL v5.0</b>\n\n"
        "Terminal de inteligencia P2P multi-exchange (<b>Binance &amp; Bybit</b>).\n"
        "<i>Decisiones de arbitraje respaldadas por microestructura en tiempo real, "
        "Survival Spread neto y alertas inteligentes.</i>\n\n"
        "⚡ <b>Operativa Diaria:</b> Spreads, Tasas Fiat, Arbitraje y Alertas.\n"
        "🔬 <b>Análisis Avanzado:</b> Real Flow, Muros, Merchants, MPI e IA.\n\n"
        "Selecciona un módulo en el panel o escribe <code>/help</code> para ver todos los comandos:"
    )
    
    keyboard = [
        [
            InlineKeyboardButton("📊 Spreads & Bancos", callback_data="menu_spread"),
            InlineKeyboardButton("💼 Tasas & Fiat", callback_data="menu_fiat")
        ],
        [
            InlineKeyboardButton("📈 Volumen & Flujo", callback_data="menu_volume"),
            InlineKeyboardButton("🧱 Profundidad/Muros", callback_data="menu_depth")
        ],
        [
            InlineKeyboardButton("👤 Intel de Merchants", callback_data="menu_merchant"),
            InlineKeyboardButton("🧪 Microestructura", callback_data="menu_market")
        ],
        [
            InlineKeyboardButton("🌐 Acceso Web (Dashboard)", callback_data="run_web")
        ],
        [
            InlineKeyboardButton("⚙️ Configurar Bot", callback_data="config_main"),
            InlineKeyboardButton("❓ Ayuda / Help", callback_data="menu_help")
        ]
    ]
    
    # Agregar botón CSO si es el dueño
    if str(update.effective_chat.id) == str(OWNER_ID):
        keyboard.append([InlineKeyboardButton("👑 Consola Estratégica CSO", callback_data="cso_resumen")])

    reply_markup_inline = InlineKeyboardMarkup(keyboard)
    
    # Teclado persistente (ReplyKeyboardMarkup) para acceso rápido
    from telegram import ReplyKeyboardMarkup, KeyboardButton
    reply_keyboard = [
        [KeyboardButton("📊 Dashboard P2P"), KeyboardButton("⚡ Spread Rápido")],
        [KeyboardButton("🌊 Real Flow (1h)"), KeyboardButton("👤 Mi Perfil")]
    ]
    reply_markup_persistent = ReplyKeyboardMarkup(reply_keyboard, resize_keyboard=True)

    await context.bot.send_message(
        chat_id=update.effective_chat.id,
        text=texto,
        parse_mode=ParseMode.HTML,
        reply_markup=reply_markup_inline
    )
    
    # Enviar el teclado persistente por separado o junto
    # En este caso, lo enviamos en un mensaje de bienvenida si es la primera vez o siempre que se pida start
    await context.bot.send_message(
        chat_id=update.effective_chat.id,
        text="⌨️ <i>Acceso rápido habilitado en tu teclado inferior.</i>",
        parse_mode=ParseMode.HTML,
        reply_markup=reply_markup_persistent
    )



async def handle_quick_menu(update, context):
    """Procesador de los botones de texto del teclado persistente (ReplyKeyboardMarkup)."""
    text = update.message.text
    if "Dashboard" in text: await cmd_start(update, context)
    elif "Spread" in text: await cmd_spread(update, context)
    elif "Real Flow" in text:
        context.args = ["FLOW"]
        await cmd_volume(update, context)
    elif "Mi Perfil" in text:
        user_id = str(update.effective_user.id)
        # Forzar modo user para que cualquiera vea su perfil pero no el dashboard CSO completo
        from services.analytics.usage import generate_cso_report
        report = generate_cso_report(mode="user", target_id=user_id)
        await context.bot.send_message(chat_id=update.effective_chat.id, text=report, parse_mode=ParseMode.HTML)

async def cmd_disclaimer(update, context):
    """Comando /disclaimer — Descargo de responsabilidad legal."""
    texto = (
        "⚖️ <b>DESCARGO DE RESPONSABILIDAD (DISCLAIMER)</b>\n\n"
        "1. <b>Naturaleza de la Información:</b> FastMoney Terminal es una herramienta de análisis estadístico descriptivo. Toda la información mostrada proviene de datos públicos de exchanges de terceros.\n\n"
        "2. <b>No Asesoría:</b> Ninguna métrica, ranking o análisis proporcionado por este bot constituye asesoría financiera, sugerencia de inversión, o señales de compra/venta.\n\n"
        "3. <b>Riesgos:</b> El mercado P2P y las criptomonedas son altamente volátiles. El usuario es el único responsable de sus decisiones operativas y de la gestión de su capital.\n\n"
        "4. <b>Sin Afiliación:</b> Este software no tiene ninguna afiliación oficial con Binance, Bybit, OKX ni ninguna entidad bancaria mencionada en los reportes.\n\n"
        "5. <b>Probabilidad vs Certeza:</b> Los modelos de automatización e inteligencia de mercado son probabilísticos y se basan en patrones observados; no garantizan la identidad o intención de los participantes del mercado."
    )
    await context.bot.send_message(chat_id=update.effective_chat.id, text=texto, parse_mode=ParseMode.HTML)



async def cmd_help(update, context):
    """Comando /help — Documentación detallada v5.0 (Operativa Diaria vs. Análisis Avanzado)."""
    texto = (
        "📚 <b>CENTRO DE AYUDA — FASTMONEY TERMINAL v5.0</b>\n\n"
        "⚡ <b>OPERATIVA DIARIA</b>\n"
        "• <code>/start</code> — Dashboard P2P interactivo y teclado rápido.\n"
        "• <code>/web</code> — Enlace directo y clave personal para el Dashboard Web.\n"
        "• <code>/TASA [exchange]</code> — Tasas oficiales (Mediana Profunda).\n"
        "• <code>/COP</code> | <code>/VES</code> | <code>/CLP</code> | <code>/ARS</code> — Resumen rápido por fiat.\n"
        "• <code>/ARBITRAJE [exchange]</code> — Eficiencia del corredor COP/VES.\n"
        "• <code>/spread</code> — Menú interactivo de spread (Top 5, 24h, 7d, umbrales).\n"
        "• <code>/spread N</code> | <code>N-M</code> | <code>X%</code> | <code>X-Y%</code> | <code>&gt;X</code> — Posición, rango o viabilidad.\n"
        "• <code>/spread dia</code> | <code>/spread semana</code> — Mapas de calor 24h y 7d.\n"
        "• <code>/spread [banco]</code> — Spread filtrado por método de pago.\n"
        "• <code>/config</code> | <code>/moneda</code> — Selector de Exchange (Binance/Bybit) y Fiat.\n"
        "• <code>/config cost &lt;valor&gt;</code> — Costo operativo (%) para Survival Spread neto.\n\n"
        "🔬 <b>ANÁLISIS AVANZADO</b>\n"
        "• <code>/volume</code> | <code>/volume flow</code> — Liquidez expuesta vs. Real Flow (1h).\n"
        "• <code>/depth [banco]</code> | <code>/depth muro</code> — Slippage por ticket y muros de liquidez.\n"
        "• <code>/volatilidad</code> — Coeficiente de variación y estado térmico.\n"
        "• <code>/market</code> — Market Pressure Index (MPI) y detección de spoofing.\n"
        "• <code>/merchant @user</code> | <code>top</code> | <code>buy</code> | <code>sell</code> — Perfil y rankings.\n"
        "• <code>/merchant auto</code> | <code>liquid</code> | <code>stable</code> | <code>search &lt;txt&gt;</code> — Intel forense.\n"
        "• <code>/BUCKETS [par] [n]</code> — Últimos buckets agregados de 10 min.\n"
        "• <code>/ia &lt;pregunta&gt;</code> — Analista P2P asistido por Google Gemini (opcional).\n\n"
        "⏰ <b>AUTOMATIZACIÓN &amp; ALERTAS</b>\n"
        "• <code>/auto [cmd] [opciones] [min]</code> — Reportes periódicos automáticos.\n"
        "• <code>/auto spread &gt; [umbral] [min]</code> — Alerta condicional de spread neto.\n"
        "• <code>/my_autos</code> | <code>/stop_auto [ID]</code> — Ver y cancelar alertas activas.\n\n"
        "💎 <b>CUENTA &amp; LEGAL</b>\n"
        "• <code>/planes</code> | <code>/donar</code> — Planes y apoyo al proyecto.\n"
        "• <code>/disclaimer</code> — Descargo de responsabilidad legal.\n\n"
        "💡 <i>Todos los comandos analíticos aceptan override opcional de exchange y fiat "
        "(ej. <code>/spread bybit ves</code>).</i>"
    )
    await context.bot.send_message(
        chat_id=update.effective_chat.id,
        text=texto,
        parse_mode=ParseMode.HTML
    )


@rate_limited("/TASA")
async def cmd_tasa(update, context):
    """Comando /TASA — Tasas oficiales."""
    chat_id = update.effective_chat.id
    try:
        data = None
        source_note = ""

        user_ex = get_user_exchange(update.effective_user.id).upper()
        if context.args and context.args[0].upper() in ["BINANCE", "BYBIT"]:
            user_ex = context.args[0].upper()
            
        # Try from RAM
        data = pipeline.build_data_from_ram(CONFIG, curr_ex=user_ex)
        if data:
            source_note = " (RAM)"

        if not data or not data.get("tasas_remesas"):
            await context.bot.send_message(chat_id=chat_id, text="⚠️ Sin datos disponibles")
            return

        txt = notifier.format_tasa(data)
        if source_note:
            txt += f"\n\n⚙️ <i>Fuente: {source_note}</i>"

        await context.bot.send_message(
            chat_id=chat_id,
            text=txt,
            parse_mode=ParseMode.HTML
        )
    except Exception as e:
        logger.exception(f"Error en /TASA: {e}")
        await context.bot.send_message(chat_id=chat_id, text=f"❌ Error: {e}")


@rate_limited("/COP")
async def cmd_cop(update, context):
    """Comando /COP."""
    chat_id = update.effective_chat.id
    try:
        user_ex = get_user_exchange(update.effective_user.id).upper()
        if context.args and context.args[0].upper() in ["BINANCE", "BYBIT"]:
            user_ex = context.args[0].upper()
        data = pipeline.build_data_from_ram(CONFIG, curr_ex=user_ex)
        if not data:
            await context.bot.send_message(chat_id=chat_id, text="⚠️ Sin datos disponibles")
            return
        txt = notifier.format_compact_market("COP", data)
        await context.bot.send_message(
            chat_id=chat_id,
            text=txt,
            parse_mode=ParseMode.HTML
        )
    except Exception as e:
        logger.exception(f"Error en /COP: {e}")
        await context.bot.send_message(chat_id=chat_id, text=f"❌ Error: {e}")


@rate_limited("/VES")
async def cmd_ves(update, context):
    """Comando /VES."""
    chat_id = update.effective_chat.id
    try:
        user_ex = get_user_exchange(update.effective_user.id).upper()
        if context.args and context.args[0].upper() in ["BINANCE", "BYBIT"]:
            user_ex = context.args[0].upper()
        data = pipeline.build_data_from_ram(CONFIG, curr_ex=user_ex)
        if not data:
            await context.bot.send_message(chat_id=chat_id, text="⚠️ Sin datos disponibles")
            return
        txt = notifier.format_compact_market("VES", data)
        await context.bot.send_message(
            chat_id=chat_id,
            text=txt,
            parse_mode=ParseMode.HTML
        )
    except Exception as e:
        logger.exception(f"Error en /VES: {e}")
        await context.bot.send_message(chat_id=chat_id, text=f"❌ Error: {e}")


@rate_limited("/CLP")
async def cmd_clp(update, context):
    """Comando /CLP."""
    chat_id = update.effective_chat.id
    try:
        user_ex = get_user_exchange(update.effective_user.id).upper()
        if context.args and context.args[0].upper() in ["BINANCE", "BYBIT"]:
            user_ex = context.args[0].upper()
        data = pipeline.build_data_from_ram(CONFIG, curr_ex=user_ex)
        if not data:
            await context.bot.send_message(chat_id=chat_id, text="⚠️ Sin datos disponibles")
            return
        txt = notifier.format_compact_market("CLP", data)
        await context.bot.send_message(
            chat_id=chat_id,
            text=txt,
            parse_mode=ParseMode.HTML
        )
    except Exception as e:
        logger.exception(f"Error en /CLP: {e}")
        await context.bot.send_message(chat_id=chat_id, text=f"❌ Error: {e}")


@rate_limited("/ARS")
async def cmd_ars(update, context):
    """Comando /ARS."""
    chat_id = update.effective_chat.id
    try:
        user_ex = get_user_exchange(update.effective_user.id).upper()
        if context.args and context.args[0].upper() in ["BINANCE", "BYBIT"]:
            user_ex = context.args[0].upper()
        data = pipeline.build_data_from_ram(CONFIG, curr_ex=user_ex)
        if not data:
            await context.bot.send_message(chat_id=chat_id, text="⚠️ Sin datos disponibles")
            return
        txt = notifier.format_compact_market("ARS", data)
        await context.bot.send_message(
            chat_id=chat_id,
            text=txt,
            parse_mode=ParseMode.HTML
        )
    except Exception as e:
        logger.exception(f"Error en /ARS: {e}")
        await context.bot.send_message(chat_id=chat_id, text=f"❌ Error: {e}")


@rate_limited("/ARBITRAJE")
async def cmd_arbitraje(update, context):
    """Comando /ARBITRAJE — Análisis de arbitraje."""
    chat_id = update.effective_chat.id
    try:
        user_ex = get_user_exchange(update.effective_user.id).upper()
        if context.args and context.args[0].upper() in ["BINANCE", "BYBIT"]:
            user_ex = context.args[0].upper()
        data = pipeline.build_data_from_ram(CONFIG, curr_ex=user_ex)
        arb = data.get("arbitraje", {})
        remesas = data.get("tasas_remesas", {})

        tasa_p2p = arb.get("tasa_p2p")
        eff = arb.get("eficiencia_pct")
        tasa_ref = remesas.get("cop_ves_5pct")

        lines = ["✈️ <b>ARBITRAJE CROSS-BORDER (COP/VES)</b>", ""]

        if tasa_p2p:
            lines.append(
                f"• Tasa Implícita P2P: <b>{tasa_p2p:.2f}</b> COP/VES")
            if tasa_ref:
                lines.append(
                    f"• Tasa Referencial: <b>{tasa_ref:.2f}</b> COP/VES")
                # Eficiencia: cuanto menos COP necesitemos, mejor para el remitente
                diff_pct = (tasa_p2p / tasa_ref - 1) * 100
                lines.append(f"• Diferencia: <b>{diff_pct:+.2f}%</b>")

                if diff_pct < 0:
                    lines.append(
                        "\n✅ <b>Oportunidad:</b> El corredor P2P es más eficiente actualmente.")
                else:
                    lines.append(
                        "\n⚠️ <b>Nota:</b> La tasa de remesa es más competitiva que el P2P.")

        lines.append(
            "\n💡 <i>La tasa implícita incluye un 0.16% de comisión por cada tramo (vía USDT).</i>")

        await context.bot.send_message(
            chat_id=chat_id,
            text="\n".join(lines) + ai_meta(arb),
            parse_mode=ParseMode.HTML
        )
    except Exception as e:
        logger.exception(f"Error en /ARBITRAJE: {e}")
        await context.bot.send_message(chat_id=chat_id, text=f"❌ Error: {e}")


async def cmd_config(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Nivel 1: Menú de selección de Exchange y Configuración de Costos."""
    user_id = update.effective_user.id
    from core.user_db import get_user_exchange, get_user_currency, get_user_operational_cost, set_user_operational_cost
    
    # Subcomando: /config cost <valor>
    if context.args and context.args[0].lower() == 'cost':
        try:
            cost = float(context.args[1])
            set_user_operational_cost(user_id, cost)
            await update.message.reply_html(f"✅ <b>Costo Operativo Configurado: {cost:.2f}%</b>\n\nEste valor se descontará de tus análisis de spread para mostrar el rendimiento neto.")
            return
        except (ValueError, IndexError):
            await update.message.reply_html("❌ Uso: <code>/config cost &lt;valor&gt;</code>\nEjemplo: <code>/config cost 0.56</code> (4x1000 + Comisiones)")
            return

    curr_ex = get_user_exchange(user_id)
    curr_fi = get_user_currency(user_id)
    curr_co = get_user_operational_cost(user_id)

    keyboard = [
        [
            InlineKeyboardButton(f"Binance {'✅' if curr_ex == 'binance' else ''}", callback_data="ex_binance"),
            InlineKeyboardButton(f"Bybit {'✅' if curr_ex == 'bybit' else ''}", callback_data="ex_bybit"),
            InlineKeyboardButton(f"OKX {'⏳' if curr_ex == 'okx' else ''}", callback_data="ex_okx"),
        ]
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)

    msg = (
        "⚙️ <b>CONFIGURACIÓN DE TERMINAL</b>\n\n"
        f"🏦 Mercado: <b>{curr_ex.upper()}</b>\n"
        f"💱 Moneda Base: <b>{curr_fi.upper()}</b>\n"
        f"🚢 Costo Op: <b>{curr_co:.2f}%</b> {'(Personalizado)' if curr_co > 0 else '(Sin configurar)'}\n\n"
        "💡 <i>Para cambiar tu costo operativo usa:</i>\n<code>/config cost &lt;valor&gt;</code>\n\n"
        "Selecciona el <b>Exchange</b>:"
    )
    
    if update.message:
        await update.message.reply_text(msg, reply_markup=reply_markup, parse_mode=ParseMode.HTML)
    else:
        await update.callback_query.answer()
        await update.callback_query.edit_message_text(msg, reply_markup=reply_markup, parse_mode=ParseMode.HTML)


async def cb_exchange(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Maneja la selección de exchange y pasa al Nivel 2 (Moneda)."""
    query = update.callback_query
    user_id = update.effective_user.id
    ex_name = query.data.replace("ex_", "")

    if ex_name == 'okx':
        await query.answer("⚠️ Función disponible próximamente", show_alert=True)
        return

    from core.user_db import set_user_exchange
    set_user_exchange(user_id, ex_name)
    await query.answer(f"Mercado: {ex_name.upper()}")

    # Nivel 2: Seleccionar Moneda
    keyboard = [
        [
            InlineKeyboardButton("🇨🇴 COP", callback_data="curr_COP"),
            InlineKeyboardButton("🇻🇪 VES", callback_data="curr_VES"),
        ],
        [
            InlineKeyboardButton("🇦🇷 ARS", callback_data="curr_ARS"),
            InlineKeyboardButton("🇨🇱 CLP", callback_data="curr_CLP"),
        ],
        [InlineKeyboardButton("⬅️ Volver al Exchange", callback_data="config_main")]
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)

    await query.edit_message_text(
        text=f"🏦 Mercado: <b>{ex_name.upper()}</b>\n\n"
             "Ahora selecciona la <b>Moneda Fiat</b> base:",
        reply_markup=reply_markup,
        parse_mode=ParseMode.HTML
    )


async def cb_currency(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Finaliza la configuración guardando la moneda."""
    query = update.callback_query
    user_id = update.effective_user.id
    new_curr = query.data.replace("curr_", "")

    from core.user_db import set_user_currency, get_user_exchange
    set_user_currency(user_id, new_curr)
    curr_ex = get_user_exchange(user_id)
    
    await query.answer(f"Configuración guardada: {curr_ex.upper()} | {new_curr}")

    await query.edit_message_text(
        text=f"✅ <b>Terminal Configurada</b>\n\n"
             f"🏦 Exchange: <b>{curr_ex.upper()}</b>\n"
             f"💱 Moneda: <b>{new_curr}</b>\n\n"
             "Los análisis automáticos ahora reflejarán estas preferencias.",
        parse_mode=ParseMode.HTML,
        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⚙️ Re-configurar", callback_data="config_main")]])
    )


async def cmd_auto_on(update, context):
    """Comando /auto_on — Activar envíos automáticos."""
    # Verificar permisos (solo OWNER_ID)
    if str(update.effective_chat.id) != str(OWNER_ID):
        await context.bot.send_message(
            chat_id=update.effective_chat.id,
            text="⚠️ Este comando solo está disponible para el administrador."
        )
        return

    # Verificar si ya hay un job activo
    jobs = context.job_queue.get_jobs_by_name("auto_tasa")
    if jobs:
        await context.bot.send_message(
            chat_id=update.effective_chat.id,
            text="✅ El modo automático ya está activo."
        )
        return

    # Obtener intervalo (default 3600s = 1 hora)
    try:
        interval = int(context.args[0]) if context.args else 3600
    except (ValueError, IndexError):
        interval = 3600

    # Job
    async def job_send_tasa(context):
        try:
            data = pipeline.build_data_from_ram(CONFIG)
            msg = notifier.format_tasa(data)
            await context.bot.send_message(chat_id=CHAT_ID, text=msg, parse_mode=ParseMode.HTML)
            logger.info(f"Auto-tasa enviada a {CHAT_ID}")
        except Exception as e:
            logger.exception(f"Error en job auto_tasa: {e}")
            try:
                await context.bot.send_message(
                    chat_id=OWNER_ID,
                    text=f"⚠️ Error en auto-tasa: {e}"
                )
            except Exception:
                pass

    # Registrar job
    context.job_queue.run_repeating(
        job_send_tasa, interval=interval, first=5, name="auto_tasa")

    minutes = max(1, int(interval / 60))
    await context.bot.send_message(
        chat_id=update.effective_chat.id,
        text=f"💱 Envíos automáticos ACTIVADOS cada {minutes} minuto(s)."
    )
    logger.info(f"Auto-tasa activado cada {interval}s")


async def cmd_auto_off(update, context):
    """Comando /auto_off — Desactivar envíos automáticos."""
    # Verificar permisos
    if str(update.effective_chat.id) != str(OWNER_ID):
        await context.bot.send_message(
            chat_id=update.effective_chat.id,
            text="⚠️ Solo el administrador puede usar este comando."
        )
        return

    jobs = context.job_queue.get_jobs_by_name("auto_tasa")
    if not jobs:
        await context.bot.send_message(
            chat_id=update.effective_chat.id,
            text="⚠️ No hay tareas automáticas activas."
        )
        return

    for job in jobs:
        job.schedule_removal()

    await context.bot.send_message(
        chat_id=update.effective_chat.id,
        text="🛑 Envíos automáticos desactivados."
    )
    logger.info("Auto-tasa desactivado")


async def cmd_buckets(update, context):
    """Comando /BUCKETS [pair] [n] — Muestra los últimos n buckets agregados (10m)."""
    chat_id = update.effective_chat.id
    await context.bot.send_message(chat_id=chat_id, text="⏳ Consultando buckets recientes...")

    from core.user_db import get_user_exchange
    user_ex = get_user_exchange(update.effective_chat.id).upper()
    try:
        pair = f"{user_ex}_" + (context.args[0].upper() if context.args else "USDT-COP")
    except Exception:
        pair = f"{user_ex}_USDT-COP"
    try:
        n = int(context.args[1]) if len(context.args) > 1 else 5
    except Exception:
        n = 5

    try:
        rows = db.fetch_recent_aggregates(pair, limit=n)
        if not rows:
            await context.bot.send_message(chat_id=chat_id, text=f"⚠️ No hay buckets recientes para {pair}")
            return

        lines = [f"📦 Buckets recientes — {pair} (n={len(rows)})"]
        for r in rows:
            bs = r.get('bucket_start')
            avg = r.get('avg_price')
            vol = r.get('volume')
            sp = r.get('spread_pct')
            vola = r.get('volatility')
            avg_s = f"{avg:.4f}" if isinstance(avg, (int, float)) else "N/D"
            vol_s = f"{vol:.2f}" if isinstance(vol, (int, float)) else "N/D"
            sp_s = f"{sp:.2f}%" if isinstance(sp, (int, float)) else "N/D"
            vola_s = f"{vola:.4f}" if isinstance(vola, (int, float)) else "N/D"
            lines.append(
                f"• {bs} — avg: {avg_s} vol: {vol_s} spread: {sp_s} volat: {vola_s}")

        msg = "\n".join(lines)
        await context.bot.send_message(chat_id=chat_id, text=msg, parse_mode=ParseMode.HTML)
    except Exception as e:
        logger.exception(f"Error en /BUCKETS: {e}")
        await context.bot.send_message(chat_id=chat_id, text=f"❌ Error: {e}")


async def cmd_cso(update, context):
    """Comando /cso [admin/mercado/user] [target_id] — Reporte Estratégico (Solo Admin)."""
    if str(update.effective_chat.id) != str(OWNER_ID):
        await context.bot.send_message(chat_id=update.effective_chat.id, text="⚠️ Comando reservado para el CSO (Admin).")
        return

    mode = context.args[0].lower() if context.args else "resumen"
    target_id = context.args[1] if len(context.args) > 1 else None

    # Si se usa /user [id], redirigimos a mode="user" (sin args -> resumen global de usuarios beta)
    msg_text = getattr(getattr(update, "message", None), "text", "") or ""
    if msg_text.startswith('/user'):
        mode = "user"
        target_id = context.args[0] if context.args else None

    from services.analytics.usage import generate_cso_report
    await context.bot.send_message(chat_id=update.effective_chat.id, text=f"⏳ Generando reporte CSO ({mode})...")
    
    try:
        report = generate_cso_report(mode, target_id)
        
        # Opcional: Agregar botones para cambio rápido de vista
        from telegram import InlineKeyboardButton, InlineKeyboardMarkup
        keyboard = [
            [
                InlineKeyboardButton("📊 Resumen", callback_data="cso_resumen"),
                InlineKeyboardButton("👑 Admin", callback_data="cso_admin")
            ],
            [
                InlineKeyboardButton("📈 Mercado", callback_data="cso_mercado"),
                InlineKeyboardButton("🏆 Top Users", callback_data="cso_user")
            ],
            [
                InlineKeyboardButton("🚀 Growth & Profit", callback_data="cso_growth")
            ]
        ]
        reply_markup = InlineKeyboardMarkup(keyboard)

        await context.bot.send_message(
            chat_id=update.effective_chat.id,
            text=report,
            parse_mode=ParseMode.HTML,
            reply_markup=reply_markup
        )
    except Exception as e:
        logger.exception(f"Error en /cso: {e}")
        await context.bot.send_message(chat_id=update.effective_chat.id, text=f"❌ Error: {e}")


async def cmd_announce(update, context):
    """Envía un mensaje a todos los usuarios que han usado el bot (Solo Admin)."""
    if str(update.effective_chat.id) != str(OWNER_ID):
        return

    if not context.args:
        await update.message.reply_html("ℹ️ Uso: <code>/announce [mensaje]</code>")
        return

    msg_text = " ".join(context.args)
    full_msg = f"📣 <b>COMUNICADO OFICIAL FASTMONEY Bot</b>\n\n{msg_text}"
    
    import sqlite3
    from core.user_db import DB_PATH
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    cur.execute("SELECT DISTINCT user_id FROM bot_usage_logs")
    users = [r[0] for r in cur.fetchall()]
    conn.close()

    await update.message.reply_text(f"🚀 Iniciando difusión a {len(users)} usuarios...")
    
    success = 0
    fail = 0
    for uid in users:
        try:
            await context.bot.send_message(chat_id=int(uid), text=full_msg, parse_mode=ParseMode.HTML)
            success += 1
            await asyncio.sleep(0.05) # Rate limit para Telegram
        except:
            fail += 1
    
    await update.message.reply_text(f"✅ Difusión completada.\nÉxito: {success}\nFallidos: {fail} (Posiblemente bloquearon al bot).")


async def cb_cso_switch(update, context):
    """Maneja el cambio de vista en el reporte CSO vía botones."""
    query = update.callback_query
    if str(update.effective_chat.id) != str(OWNER_ID):
        await query.answer("⚠️ Acceso restringido al administrador.", show_alert=True)
        return
    await query.answer()
    
    mode = query.data.replace("cso_", "")
    from services.analytics.usage import generate_cso_report
    
    try:
        report = generate_cso_report(mode)
        
        from telegram import InlineKeyboardButton, InlineKeyboardMarkup
        keyboard = [
            [
                InlineKeyboardButton("📊 Resumen", callback_data="cso_resumen"),
                InlineKeyboardButton("👑 Admin", callback_data="cso_admin")
            ],
            [
                InlineKeyboardButton("📈 Mercado", callback_data="cso_mercado"),
                InlineKeyboardButton("🏆 Top Users", callback_data="cso_user")
            ],
            [
                InlineKeyboardButton("🚀 Growth & Profit", callback_data="cso_growth")
            ]
        ]
        reply_markup = InlineKeyboardMarkup(keyboard)

        await query.edit_message_text(
            text=report,
            parse_mode=ParseMode.HTML,
            reply_markup=reply_markup
        )
    except Exception as e:
        logger.error(f"Error en cb_cso_switch: {e}")


async def cb_menu_router(update, context):
    """Router principal para todos los menús interactivos de navegación."""
    query = update.callback_query
    await query.answer()
    
    action = query.data.replace("menu_", "")
    
    # 1. Menú Spread
    if action == "spread":
        text = "<b>📈 ANÁLISIS DE SPREAD & BANCOS</b>\n\nSelecciona el tipo de análisis que deseas realizar:"
        keyboard = [
            [InlineKeyboardButton("📊 Spread General (Top 5)", callback_data="run_spread")],
            [InlineKeyboardButton("🕒 Historial 24h (Heatmap)", callback_data="run_spread_dia")],
            [InlineKeyboardButton("📅 Comparativa Semanal", callback_data="run_spread_semana")],
            [InlineKeyboardButton("⚖️ Ver por Umbral", callback_data="menu_spread_thresholds")],
            [InlineKeyboardButton("❓ Ayuda de Filtros", callback_data="menu_spread_help")],
            [InlineKeyboardButton("🔙 Volver al Inicio", callback_data="menu_start")]
        ]
        await query.edit_message_text(text=text, parse_mode=ParseMode.HTML, reply_markup=InlineKeyboardMarkup(keyboard))

    # 1.1 Ayuda de Filtro (Bancos/Argumentos)
    elif action == "spread_help":
        text = (
            "<b>🔍 CÓMO FILTRAR POR MÉTODO DE PAGO</b>\n\n"
            "Para un análisis profundo por banco, escribe el comando seguido del nombre (sin espacios):\n\n"
            "• <code>/spread banesco</code>\n"
            "• <code>/spread mercantil</code>\n"
            "• <code>/spread daviplata</code>\n\n"
            "<i>Nota: Funciona con cualquier banco disponible en el mercado configurado.</i>"
        )
        keyboard = [[InlineKeyboardButton("🔙 Atrás", callback_data="menu_spread")]]
        await query.edit_message_text(text=text, parse_mode=ParseMode.HTML, reply_markup=InlineKeyboardMarkup(keyboard))

    # 1.2 Sub-menú Umbrales
    elif action == "spread_thresholds":
        text = "<b>⚖️ DEFINIR UMBRAL DE RENTABILIDAD</b>\n\nFiltra el mercado para ver oportunidades de spread mínimo:"
        keyboard = [
            [InlineKeyboardButton("> 0.5%", callback_data="run_spread_>0.5"), InlineKeyboardButton("> 1.0%", callback_data="run_spread_>1.0")],
            [InlineKeyboardButton("> 1.5%", callback_data="run_spread_>1.5"), InlineKeyboardButton("> 2.0%", callback_data="run_spread_>2.0")],
            [InlineKeyboardButton("🔙 Atrás", callback_data="menu_spread")]
        ]
        await query.edit_message_text(text=text, parse_mode=ParseMode.HTML, reply_markup=InlineKeyboardMarkup(keyboard))

    # 2. Menú Volumen
    elif action == "volume":
        text = "<b>📊 LIQUIDEZ Y FLUJO REAL (Volume)</b>\n\nAnaliza la profundidad estática vs la rotación efectiva:"
        keyboard = [
            [InlineKeyboardButton("📦 Market Share (Estático)", callback_data="run_volume")],
            [InlineKeyboardButton("🌊 Real Flow (Rotación 1h)", callback_data="run_volume_flow")],
            [InlineKeyboardButton("🔙 Volver al Inicio", callback_data="menu_start")]
        ]
        await query.edit_message_text(text=text, parse_mode=ParseMode.HTML, reply_markup=InlineKeyboardMarkup(keyboard))

    # 3. Menú Fiat/Tasas
    elif action == "fiat":
        text = "<b>💼 TASAS Y PRECIOS FIAT</b>\n\nConsulta rápida de precios de referencia (Mediana Profunda):"
        keyboard = [
            [InlineKeyboardButton("🇨🇴 USDT-COP", callback_data="run_cop"), InlineKeyboardButton("🇻🇪 USDT-VES", callback_data="run_ves")],
            [InlineKeyboardButton("🇨🇱 USDT-CLP", callback_data="run_clp"), InlineKeyboardButton("🇦🇷 USDT-ARS", callback_data="run_ars")],
            [InlineKeyboardButton("📈 Ver Tasa Oficial", callback_data="run_tasa")],
            [InlineKeyboardButton("🔙 Volver al Inicio", callback_data="menu_start")]
        ]
        await query.edit_message_text(text=text, parse_mode=ParseMode.HTML, reply_markup=InlineKeyboardMarkup(keyboard))

    # 3.5 Menú Profundidad
    elif action == "depth":
        text = "<b>🧱 ANÁLISIS DE PROFUNDIDAD Y MUROS</b>\n\nSimula el impacto de órdenes grandes en el precio:"
        keyboard = [
            [InlineKeyboardButton("📉 Slippage General", callback_data="run_depth")],
            [InlineKeyboardButton("🧱 Ver Muros de Liquidez", callback_data="run_depth_muro")],
            [InlineKeyboardButton("🔙 Volver al Inicio", callback_data="menu_start")]
        ]
        await query.edit_message_text(text=text, parse_mode=ParseMode.HTML, reply_markup=InlineKeyboardMarkup(keyboard))

    # 4. Menú Merchant
    elif action == "merchant":
        text = "<b>👤 INTELIGENCIA DE PARTICIPANTES</b>\n\nAnaliza perfiles de comerciantes y niveles de automatización:"
        keyboard = [
            [InlineKeyboardButton("🤖 Automation Intelligence", callback_data="run_merchant_auto")],
            [InlineKeyboardButton("💧 Market Makers (Liquidez)", callback_data="run_merchant_liquid")],
            [InlineKeyboardButton("🔙 Volver al Inicio", callback_data="menu_start")]
        ]
        await query.edit_message_text(text=text, parse_mode=ParseMode.HTML, reply_markup=InlineKeyboardMarkup(keyboard))

    # 5. Menú Mercado / Microestructura
    elif action == "market":
        context.args = [] # reset args
        await cmd_market(update, context)

    # 6. Volver al Inicio
    elif action == "start":
        texto = (
            "👋 <b>FASTMONEY TERMINAL v5.0 — DASHBOARD P2P</b>\n\n"
            "⚡ <b>Operativa Diaria:</b> Spreads, Tasas Fiat y Configuración.\n"
            "🔬 <b>Análisis Avanzado:</b> Volumen, Muros, Merchants y Microestructura.\n\n"
            "Selecciona un área para explorar:"
        )
        keyboard = [
            [InlineKeyboardButton("📊 Spreads & Bancos", callback_data="menu_spread"), InlineKeyboardButton("💼 Tasas & Fiat", callback_data="menu_fiat")],
            [InlineKeyboardButton("📈 Volumen & Flujo", callback_data="menu_volume"), InlineKeyboardButton("🧱 Profundidad/Muros", callback_data="menu_depth")],
            [InlineKeyboardButton("👤 Intel de Merchants", callback_data="menu_merchant"), InlineKeyboardButton("🧪 Microestructura", callback_data="menu_market")],
            [InlineKeyboardButton("🌐 Acceso Web (Dashboard)", callback_data="run_web")],
            [InlineKeyboardButton("⚙️ Configurar Bot", callback_data="config_main"), InlineKeyboardButton("❓ Ayuda / Help", callback_data="menu_help")]
        ]
        if str(update.effective_chat.id) == str(OWNER_ID):
            keyboard.append([InlineKeyboardButton("👑 Consola Estratégica CSO", callback_data="cso_resumen")])
        await query.edit_message_text(text=texto, parse_mode=ParseMode.HTML, reply_markup=InlineKeyboardMarkup(keyboard))

    # 5. Ayuda / Help
    elif action == "help":
        await cmd_help(update, context) # Reutilizamos el comando help

async def cb_run_command(update, context):
    """Ejecuta los comandos reales disparados por botones."""
    query = update.callback_query
    await query.answer()
    
    data = query.data.replace("run_", "")
    parts = data.split("_")
    base_cmd = parts[0]
    args = parts[1:]
    
    # Inyectar argumentos en el contexto para simular comando real
    context.args = [a.upper() for a in args]
    
    # Mapeo de routers
    if base_cmd == "spread": await cmd_spread(update, context)
    elif base_cmd == "volume": await cmd_volume(update, context)
    elif base_cmd == "merchant": await cmd_merchant(update, context)
    elif base_cmd == "depth": await cmd_depth(update, context)
    elif base_cmd == "cop": await cmd_cop(update, context)
    elif base_cmd == "ves": await cmd_ves(update, context)
    elif base_cmd == "clp": await cmd_clp(update, context)
    elif base_cmd == "ars": await cmd_ars(update, context)
    elif base_cmd == "tasa": await cmd_tasa(update, context)
    elif base_cmd == "market": await cmd_market(update, context)
    elif base_cmd == "web": await cmd_web(update, context)


def _resolve_web_public_url() -> str:
    """Resuelve la URL pública del dashboard web usando WEB_PUBLIC_URL o fallbacks de entorno."""
    from urllib.parse import urlparse

    explicit = os.getenv("WEB_PUBLIC_URL", "").strip().rstrip("/")
    if explicit:
        return explicit

    port = os.getenv("API_PORT", "8000").strip() or "8000"
    for env_key in ("VPS_PUBLIC_IP", "PUBLIC_IP"):
        raw_ip = os.getenv(env_key, "").strip().rstrip("/")
        if raw_ip:
            if raw_ip.startswith(("http://", "https://")):
                return raw_ip
            return f"http://{raw_ip}:{port}"

    webhook_url = os.getenv("WEBHOOK_URL", "").strip()
    if webhook_url:
        parsed = urlparse(webhook_url)
        if parsed.scheme and parsed.netloc:
            return f"{parsed.scheme}://{parsed.netloc}"

    api_host = os.getenv("API_HOST", "").strip()
    host = api_host if api_host and api_host != "0.0.0.0" else "127.0.0.1"
    return f"http://{host}:{port}"


def _build_web_access_message(base_url: str, token: str, rotated: bool = False) -> str:
    """Construye el mensaje HTML con el enlace de 1 clic y las instrucciones multi-dispositivo."""
    from urllib.parse import quote

    direct_url = f"{base_url}/?token={quote(token, safe='')}"
    header = (
        "🔄 <b>CLAVE WEB ROTADA — FASTMONEY DASHBOARD</b>\n"
        "<i>Tu clave anterior fue invalidada. Usa este nuevo acceso:</i>\n\n"
        if rotated
        else "🌐 <b>ACCESO PERSONAL AL DASHBOARD WEB</b>\n\n"
    )
    return (
        f"{header}"
        f"🚀 <b>Acceso en 1 clic (sin copiar claves):</b>\n"
        f"<a href=\"{direct_url}\">{direct_url}</a>\n\n"
        f"🔑 <b>Tu clave personal (X-API-Key):</b>\n"
        f"<code>{token}</code>\n\n"
        "💻 <b>¿Entras desde otro dispositivo (PC/Laptop)?</b>\n"
        f"1. Abre <code>{base_url}</code> en tu navegador.\n"
        "2. Toca <b>🔑 Cambiar API Key</b> (o en la ventana inicial de acceso).\n"
        "3. Pega tu clave personal y pulsa <b>Guardar y Conectar</b>.\n\n"
        "🛡️ <i>Tu enlace y clave son personales e intransferibles. "
        "Si necesitas renovarlos, usa <code>/web rotar</code> o el botón inferior.</i>"
    )


async def cmd_web(update, context):
    """Comando /web [rotar] — Genera o muestra el token personal y enlace directo al Dashboard Web."""
    from core.user_db import (
        get_or_create_web_token,
        is_blacklisted,
        log_usage,
        rotate_web_token,
    )
    from urllib.parse import quote

    user_id = str(update.effective_user.id)
    chat_id = update.effective_chat.id

    if is_blacklisted(user_id):
        return

    args = [str(a).lower() for a in (getattr(context, "args", None) or [])]
    should_rotate = any(a in ("rotar", "rotate", "nuevo", "new") for a in args)

    token = rotate_web_token(user_id) if should_rotate else get_or_create_web_token(user_id)
    base_url = _resolve_web_public_url()
    direct_url = f"{base_url}/?token={quote(token, safe='')}"
    texto = _build_web_access_message(base_url, token, rotated=should_rotate)

    keyboard = [
        [InlineKeyboardButton("🌐 Abrir Dashboard Web", url=direct_url)],
        [InlineKeyboardButton("🔄 Rotar Clave Web", callback_data="web_rotate")],
    ]

    log_usage(user_id, "/web", "SUCCESS", 0.0, details={"rotated": should_rotate})
    await context.bot.send_message(
        chat_id=chat_id,
        text=texto,
        parse_mode=ParseMode.HTML,
        reply_markup=InlineKeyboardMarkup(keyboard),
        disable_web_page_preview=True,
    )


async def cb_web_rotate(update, context):
    """Callback para rotar el web_token personal desde el botón inline de /web."""
    query = update.callback_query
    await query.answer("Generando nueva clave web...")
    context.args = ["rotar"]
    await cmd_web(update, context)

async def cmd_ban(update, context):
    """Comando /ban <user_id> [razon] — Agrega a un usuario a la lista negra (Solo Admin)."""
    if str(update.effective_chat.id) != str(OWNER_ID):
        return

    if not context.args:
        await context.bot.send_message(chat_id=update.effective_chat.id, text="ℹ️ Uso: /ban <user_id> [razón opcional]")
        return
    
    user_to_ban = context.args[0]
    reason = " ".join(context.args[1:]) if len(context.args) > 1 else "Abuso del bot"

    from core.user_db import set_blacklist_status
    set_blacklist_status(user_to_ban, True, reason)
    await context.bot.send_message(chat_id=update.effective_chat.id, text=f"🚫 Usuario <b>{user_to_ban}</b> ha sido añadido a la lista negra.", parse_mode=ParseMode.HTML)


async def cmd_unban(update, context):
    """Comando /unban <user_id> — Remueve un usuario de la lista negra (Solo Admin)."""
    if str(update.effective_chat.id) != str(OWNER_ID):
        return

    if not context.args:
        await context.bot.send_message(chat_id=update.effective_chat.id, text="ℹ️ Uso: /unban <user_id>")
        return

    user_to_unban = context.args[0]
    from core.user_db import set_blacklist_status
    set_blacklist_status(user_to_unban, False)
    await context.bot.send_message(chat_id=update.effective_chat.id, text=f"✅ Usuario <b>{user_to_unban}</b> ha sido desbloqueado.", parse_mode=ParseMode.HTML)


async def cmd_tier(update, context):
    """Comando /tier <user_id> <FREE|PRO|WHALE|ADMIN> — Cambia el plan de un usuario (Solo Admin)."""
    if str(update.effective_chat.id) != str(OWNER_ID):
        return

    if len(context.args) < 2:
        await update.message.reply_html("ℹ️ Uso: <code>/tier [user_id] [FREE|PRO|WHALE|ADMIN]</code>")
        return

    user_id = context.args[0]
    new_tier = context.args[1].upper()

    from core.app_config import AUTOMATION_MAX_TASKS
    if new_tier not in AUTOMATION_MAX_TASKS:
        await update.message.reply_text(f"❌ Tier inválido. Disponibles: {', '.join(AUTOMATION_MAX_TASKS.keys())}")
        return

    from core.user_db import set_user_tier
    set_user_tier(user_id, new_tier)
    
    await update.message.reply_html(f"🌟 Usuario <b>{user_id}</b> actualizado al nivel <b>{new_tier}</b>.")
    
    try:
        max_tasks = AUTOMATION_MAX_TASKS[new_tier]
        await context.bot.send_message(
            chat_id=int(user_id),
            text=(f"🎉 <b>¡Tu cuenta ha sido actualizada!</b>\n\n"
                  f"Ahora eres nivel <b>{new_tier}</b>.\n"
                  f"• Límite de automatizaciones: <b>{max_tasks}</b>\n"
                  f"• Acceso prioritario concedido."),
            parse_mode=ParseMode.HTML
        )
    except:
        pass
@rate_limited("/auto")
async def cmd_auto(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    Agenda una tarea automática periódica o una alerta condicional de spread neto.
    Ejemplos:
      - Periódico:    /auto tasa 30 | /auto spread ves 60 | /auto volume 30
      - Condicional:  /auto spread > 0.9 15 | /auto spread ves > 0.9 15
    """
    user_id = str(update.effective_user.id)
    args = context.args
    
    if len(args) < 2:
        await update.message.reply_html(
            "<b>Uso correcto:</b>\n"
            "• Periódico: <code>/auto [comando] [opciones...] [minutos]</code>\n"
            "• Alerta condicional: <code>/auto spread &gt; [umbral%] [minutos]</code>\n\n"
            "Ejemplos:\n"
            "• <code>/auto tasa 30</code>\n"
            "• <code>/auto spread ves 60</code>\n"
            "• <code>/auto spread &gt; 0.9 15</code> <i>(solo avisa si spread neto &gt; 0.9%)</i>\n"
            "• <code>/auto depth muro 45</code>\n\n"
            "<i>Mínimo: 30 min (periódico) | 5 min (alerta condicional).</i>"
        )
        return

    try:
        try:
            interval = int(args[-1])
            cmd_args = args[:-1]
        except ValueError:
            await update.message.reply_text("❌ El intervalo debe ser un número entero (minutos).")
            return

        command = cmd_args[0].lower()
        options = " ".join(cmd_args[1:]).strip()
        
        from services.users.autos import HANDLERS, parse_conditional_spread
        if command not in HANDLERS:
            await update.message.reply_html(f"❌ Comando no soportado. Disponibles: {', '.join(HANDLERS.keys())}")
            return

        cond_threshold = None
        if command == "spread":
            cond_threshold, extra_tokens = parse_conditional_spread(options)
            if ">" in options and cond_threshold is None:
                await update.message.reply_html(
                    "❌ Umbral inválido. Usa: <code>/auto spread &gt; 0.9 15</code>"
                )
                return
            if cond_threshold is not None:
                if cond_threshold <= 0 or cond_threshold > 25:
                    await update.message.reply_text("❌ El umbral de spread neto debe estar entre 0.01% y 25%.")
                    return
                prefix = " ".join(extra_tokens).strip()
                options = f"{prefix} > {cond_threshold:g}".strip()

        from core.app_config import AUTOMATION_MIN_MINUTES, AUTOMATION_CONDITIONAL_MIN_MINUTES
        min_interval = AUTOMATION_CONDITIONAL_MIN_MINUTES if cond_threshold is not None else AUTOMATION_MIN_MINUTES
        if interval < min_interval:
            await update.message.reply_text(f"❌ El intervalo mínimo para este modo es de {min_interval} minutos.")
            return

        from core import user_db, app_config
        tier = user_db.get_user_tier(user_id)
        current_tasks = user_db.get_user_tasks(user_id)
        max_allowed = app_config.AUTOMATION_MAX_TASKS.get(tier, 1)

        if len(current_tasks) >= max_allowed:
            await update.message.reply_html(
                f"⚠️ <b>Límite de automatización alcanzado</b>\n\n"
                f"Tu plan <b>{tier}</b> permite un máximo de {max_allowed} tareas activas.\n"
                f"Usa <code>/my_autos</code> para gestionar o contacta a soporte para un plan superior."
            )
            return

        task_id = user_db.add_scheduled_task(user_id, command, options, interval)
        
        from services.users.autos import add_auto_job
        task_dict = {
            'id': task_id,
            'user_id': user_id,
            'command': command,
            'options': options,
            'interval_minutes': interval
        }
        add_auto_job(context.bot, task_dict)

        if cond_threshold is not None:
            await update.message.reply_html(
                f"✅ <b>Alerta condicional creada (ID: #{task_id})</b>\n\n"
                f"• Condición: <b>Spread Neto &gt; {cond_threshold:.2f}%</b> (descontando comisiones/costos)\n"
                f"• Evaluación: Cada <b>{interval} min</b> (solo te avisa si se cumple el umbral)."
            )
        else:
            await update.message.reply_html(
                f"✅ <b>Automatización creada con éxito (ID: #{task_id})</b>\n\n"
                f"• Comando: <code>/{command} {options}</code>\n"
                f"• Frecuencia: Cada {interval} minutos.\n"
                f"• Próxima ejecución: En T+{interval} min."
            )

    except Exception as e:
        logger.exception("Error en cmd_auto")
        await update.message.reply_text(f"❌ Error interno: {e}")

@rate_limited("/my_autos")
async def cmd_my_autos(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Lista las automatizaciones activas del usuario (periódicas y condicionales)."""
    user_id = str(update.effective_user.id)
    from core import user_db
    from services.users.autos import parse_conditional_spread
    tasks = user_db.get_user_tasks(user_id)
    
    if not tasks:
        await update.message.reply_html("🔍 No tienes automatizaciones activas. Usa <code>/auto</code> para crear una.")
        return

    lines = ["📋 <b>MIS AUTOMATIZACIONES</b>", ""]
    for t in tasks:
        last = t['last_run'][:16].replace('T', ' ') if t['last_run'] else "Nunca"
        threshold = None
        if t['command'] == 'spread':
            threshold, _ = parse_conditional_spread(t['options'])
        if threshold is not None:
            mode_label = f"🎯 <b>Alerta Condicional</b> (Spread Neto &gt; {threshold:.2f}%)"
        else:
            mode_label = "🔁 <b>Reporte Periódico</b>"

        opts_display = f" {t['options']}" if t['options'] else ""
        lines.append(
            f"🆔 <b>#{t['id']}</b> — {mode_label}\n"
            f"• Regla: <code>/{t['command']}{opts_display}</code>\n"
            f"• Evaluación: cada {t['interval_minutes']} min | Último aviso: {last}\n"
            f"• Cancelar: /stop_auto_{t['id']}\n"
        )
    
    await update.message.reply_html("\n".join(lines))

@rate_limited("/stop_auto")
async def cmd_stop_auto(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Elimina una automatización: /stop_auto [ID] o /stop_auto_[ID]"""
    user_id = str(update.effective_user.id)
    args = context.args
    
    # Soporte para /stop_auto_123 (vía link de lista)
    task_id_str = None
    if not args and update.message.text:
        parts = update.message.text.split('_')
        if len(parts) >= 3: # /stop_auto_123 -> ['/stop', 'auto', '123']
            task_id_str = parts[-1]
    elif args:
        task_id_str = args[0].replace('#', '')

    if not task_id_str:
        await update.message.reply_text("❌ Uso: /stop_auto [ID]")
        return

    try:
        task_id = int(task_id_str)
        from core import user_db
        from services.users.autos import remove_auto_job
        
        if user_db.delete_task(task_id, user_id):
            remove_auto_job(task_id)
            await update.message.reply_html(f"✅ Automatización <b>#{task_id}</b> eliminada.")
        else:
            await update.message.reply_text("❌ No se encontró la tarea o no tienes permisos sobre ella.")
            
    except ValueError:
        await update.message.reply_text("❌ ID de tarea inválido.")
    except Exception as e:
        logger.exception("Error en cmd_stop_auto")
        await update.message.reply_text(f"❌ Error: {e}")


async def cmd_exc(update, context):
    """Comando /exc <user_id> <dias|admin> — Agrega excepción (VIP) (Solo Admin)."""
    if str(update.effective_chat.id) != str(OWNER_ID):
        return

    if len(context.args) < 1:
        await context.bot.send_message(chat_id=update.effective_chat.id, text="ℹ️ Uso: <code>/exc &lt;user_id&gt; &lt;dias|admin&gt;</code>", parse_mode=ParseMode.HTML)
        return

    target_id = context.args[0]
    days_input = context.args[1] if len(context.args) > 1 else "3" # Default 3 días
    
    from core.user_db import set_user_exception
    
    if days_input.lower() == "admin":
        set_user_exception(target_id, days=0, exc_type="ADMIN")
        await update.message.reply_html(f"👑 VIP Permanente (Admin) asignado a: <b>{target_id}</b>")
    else:
        try:
            days = int(days_input)
            set_user_exception(target_id, days=days, exc_type="PROMO")
            await update.message.reply_html(f"⭐ Acceso VIP por <b>{days} días</b> asignado a: <b>{target_id}</b>")
        except ValueError:
            await update.message.reply_text("❌ Error: El segundo parámetro debe ser un número de días o 'admin'.")


async def cmd_purge_autos(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Limpia TODAS las automatizaciones de la DB (Mantenimiento Admin)."""
    if str(update.effective_chat.id) != str(OWNER_ID):
        return

    from core import user_db
    import sqlite3
    from services.users.autos import stop_autos, start_autos
    
    conn = sqlite3.connect(user_db.DB_PATH)
    cur = conn.cursor()
    cur.execute("DELETE FROM scheduled_tasks")
    conn.commit()
    conn.close()
    
    # Reiniciar scheduler
    stop_autos()
    await start_autos(context.application)
    
    await update.message.reply_html("🔥 <b>¡TABLA DE AUTOMATIZACIONES PURGADA!</b>\n\nTodas las tareas activas han sido eliminadas permanentemente.")




async def _wrap_analytics(update, context, func):
    chat_id = update.effective_chat.id
    args = context.args or []
    
    cmd_name = update.message.text.split()[0].lower().replace("/", "") if (update.message and update.message.text) else ""
    if not args and cmd_name in ["spread", "volume", "merchant"]:
        from telegram import CallbackQuery
        class FakeQuery:
            def __init__(self, data): self.data = data
            async def answer(self): pass
            async def edit_message_text(self, **kwargs):
                await context.bot.send_message(chat_id=chat_id, **kwargs)
        
        fake_update = type("obj", (object,), {"callback_query": FakeQuery(f"menu_{cmd_name}")})
        await cb_menu_router(fake_update, context) # cb_menu_router is in commands.py
        return

    await context.bot.send_message(chat_id=chat_id, text="⏳ Procesando...")
    try:
        from core.user_db import get_user_currency, get_user_exchange
        from telegram import InlineKeyboardButton, InlineKeyboardMarkup
        from telegram.constants import ParseMode
        user_curr = get_user_currency(chat_id).upper()
        user_ex = get_user_exchange(chat_id).upper()
        
        # Parsing manual overrides (e.g. /spread bybit ves o /volume binance flow)
        reserved = ("DIA", "TOP", "BUY", "SELL", "BOTS", "AUTO", "LIQUID", "STABLE", "MARKET", "FLOW", "MURO", "SEMANA", "SEMANAL")
        new_args = []
        for a in args:
            up_a = a.upper()
            if up_a in ["BINANCE", "BYBIT"]:
                user_ex = up_a
            elif len(up_a) == 3 and up_a.isalpha() and up_a not in reserved:
                user_curr = up_a
            elif ("/" in up_a or "-" in up_a) and any(c.isalpha() for c in up_a):
                if "_" in up_a:
                    user_ex, up_a = up_a.split("_", 1)
                user_curr = up_a.split("-")[1] if "-" in up_a else up_a
            else:
                new_args.append(a) # Preservamos la capitalización original en reportes, o aplicamos UPPER abajo.
        
        # Envoltorio del pair para pasaje interno a handlers
        pair = f"{user_ex}_USDT-{user_curr}"
        args = new_args

        user_id_str = str(chat_id)
        txt = func(args, pair, user_id=user_id_str)
        
        cb_query = getattr(update, "callback_query", None)
        if cb_query and getattr(cb_query, "data", None) and cb_query.data.startswith("run_"):
            btn_action = cb_query.data
        elif cmd_name:
            btn_action = f"run_{cmd_name}"
            if args and len(args) == 1 and len(f"run_{cmd_name}_{args[0].lower()}") <= 64:
                btn_action = f"run_{cmd_name}_{args[0].lower()}"
        else:
            btn_action = "menu_start"
        keyboard = [[InlineKeyboardButton("🔄 Refrescar", callback_data=btn_action)]]
        
        await context.bot.send_message(
            chat_id=chat_id, 
            text=txt, 
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup(keyboard)
        )
    except Exception as e:
        import logging
        logging.getLogger(__name__).exception(f"Error en analytics command: {e}")
        await context.bot.send_message(chat_id=chat_id, text=f"❌ Error: {e}")

from services.users.manager import rate_limited
from services.analytics.spread import handle_spread
from services.analytics.merchant import handle_merchant
from services.analytics.volatility import handle_volatility
from services.analytics.volume import handle_volume
from services.analytics.depth import handle_depth
from services.analytics.microstructure import handle_market

@rate_limited("/spread")
async def cmd_spread(update, context):
    await _wrap_analytics(update, context, handle_spread)

@rate_limited("/merchant")
async def cmd_merchant(update, context):
    await _wrap_analytics(update, context, handle_merchant)

@rate_limited("/volatilidad")
async def cmd_volatilidad(update, context):
    await _wrap_analytics(update, context, handle_volatility)

@rate_limited("/volume")
async def cmd_volume(update, context):
    await _wrap_analytics(update, context, handle_volume)

@rate_limited("/depth")
async def cmd_depth(update, context):
    await _wrap_analytics(update, context, handle_depth)

@rate_limited("/market")
async def cmd_market(update, context):
    await _wrap_analytics(update, context, handle_market)

@rate_limited("/ia")
async def cmd_ia(update, context):
    """
    Motor de Consultoría P2P con IA (Google Gemini).
    Usa el motor híbrido Router -> Context -> LLM.
    """
    from services.ai.gemini_client import AI_MAINTENANCE_MESSAGE, is_ai_enabled

    if not is_ai_enabled():
        await update.message.reply_text(AI_MAINTENANCE_MESSAGE, parse_mode="HTML")
        return

    chat_id = update.effective_chat.id
    user_id = str(chat_id)
    query_text = " ".join(context.args) if context.args else ""

    # Restricción temporal: Max 2 consultas de IA por usuario
    from core.user_db import check_command_limit
    if not check_command_limit(user_id, "/ia", 2):
        await update.message.reply_text(
            "⚠️ <b>Límite de IA alcanzado</b>\n\n"
            "Temporalmente, el acceso a la consultoría con IA está limitado a <b>2 consultas diarias</b> por usuario para estabilizar el consumo de recursos.\n\n"
            "<i>Sugerencia:</i> Usa comandos como <code>/spread</code> o <code>/volume</code> para obtener datos precisos sin consumir tu cupo de IA.",
            parse_mode="HTML"
        )
        return
    
    if not query_text:
        await update.message.reply_text(
            "📍 <b>FastMoney IA Analyst</b>\n\n"
            "Hazme preguntas sobre el mercado, por ejemplo:\n"
            "• <i>¿Es buen momento para comprar?</i>\n"
            "• <i>Si mi costo es 0.5% ¿Soy rentable ahora?</i>\n"
            "• <i>Analiza la volatilidad de Bybit.</i>\n\n"
            "💡 Usa <code>/spread</code>, <code>/volume</code>, etc., para alimentar mi memoria.",
            parse_mode="HTML"
        )
        return

    try:
        # 1. Orquestación Híbrida 
        from services.ai.orchestrator import AIEngine
        from core.user_db import get_user_operational_cost

        cost = get_user_operational_cost(user_id)
        
        # 2. Bypass nativo de enrutamiento rápido (ej: "/ia spread")
        from services.ai.router import analyze_intent
        intent, is_complex = analyze_intent(query_text)
        if not is_complex:
            context.args = [] # Anti-fuga de argumentos.
            if "spread" in query_text.lower():
                await cmd_spread(update, context)
                return
            elif "market" in query_text.lower() or "micro" in query_text.lower():
                await cmd_market(update, context)
                return
            elif "volume" in query_text.lower():
                await cmd_volume(update, context)
                return

        status_msg = await update.message.reply_text("⏳ <b>Analizando mercado...</b>", parse_mode="HTML")

        import time
        start_time = time.time()

        # 3. process_query maneja el override del costo, instanciamiento LLM y postprocessing.
        response_text, processed_intent, is_complex = await AIEngine.process_query(query_text, user_id, cost)

        # Simulación de cupo:
        from services.ai.context import get_user_context
        user_ctx = get_user_context(user_id)
        if "recomiendo" in response_text.lower() or "compra" in response_text.lower():
            user_ctx.consume_allowance(500.0)

        elapsed_time = time.time() - start_time
        footer_latency = f"\n\n⏱️ <i>Latencia IA: {elapsed_time:.1f}s</i>"
        response_text += footer_latency

        # 4. Mostrar respuesta generada
        await status_msg.edit_text(response_text, parse_mode="HTML")

    except ValueError:
        pass # Optional Timeout handling can be added inside process_query
    except Exception as e:
        import traceback
        import logging
        logger = logging.getLogger(__name__)
        error_details = traceback.format_exc()
        logger.error(f"Error general en cmd_ia: {error_details}")
        try:
            await update.message.reply_text(f"❌ Hubo un error crítico:\n`{str(e)}`", parse_mode="Markdown")
        except:
            pass
