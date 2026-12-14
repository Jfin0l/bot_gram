import asyncio
import importlib.util
import os
import statistics
import sys
import types
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

from core import pipeline
from core.app_config import CONFIG
from core.ram_window import RamWindow


def _install_optional_stubs() -> None:
    """Instala stubs mínimos solo si las dependencias runtime no están presentes en el venv."""
    if "pytz" not in sys.modules and importlib.util.find_spec("pytz") is None:
        pytz_mod = types.ModuleType("pytz")
        pytz_mod.timezone = lambda _name: timezone(timedelta(hours=-5))
        sys.modules["pytz"] = pytz_mod

    if "telegram" not in sys.modules and importlib.util.find_spec("telegram") is None:
        tg_mod = types.ModuleType("telegram")
        tg_mod.Update = object
        tg_mod.Bot = object
        tg_mod.InlineKeyboardButton = lambda *a, **kw: ("btn", a, kw)
        tg_mod.InlineKeyboardMarkup = lambda *a, **kw: ("markup", a, kw)
        tg_mod.ReplyKeyboardMarkup = lambda *a, **kw: ("reply_markup", a, kw)
        tg_mod.KeyboardButton = lambda *a, **kw: ("kbtn", a, kw)

        tg_ext = types.ModuleType("telegram.ext")
        tg_ext.ApplicationBuilder = object
        tg_ext.CommandHandler = object
        tg_ext.MessageHandler = object
        tg_ext.CallbackQueryHandler = object
        tg_ext.filters = SimpleNamespace(TEXT=1, COMMAND=2, ALL=3)
        tg_ext.ContextTypes = SimpleNamespace(DEFAULT_TYPE=object)

        tg_constants = types.ModuleType("telegram.constants")
        tg_constants.ParseMode = SimpleNamespace(HTML="HTML", MARKDOWN="Markdown")

        sys.modules["telegram"] = tg_mod
        sys.modules["telegram.ext"] = tg_ext
        sys.modules["telegram.constants"] = tg_constants

    if "apscheduler" not in sys.modules and importlib.util.find_spec("apscheduler") is None:
        aps_mod = types.ModuleType("apscheduler")
        aps_sched = types.ModuleType("apscheduler.schedulers")
        aps_async = types.ModuleType("apscheduler.schedulers.asyncio")
        aps_bg = types.ModuleType("apscheduler.schedulers.background")

        class _DummyScheduler:
            running = False

            def __init__(self):
                self._jobs = {}

            def start(self):
                self.running = True

            def shutdown(self):
                self.running = False

            def get_job(self, job_id):
                return self._jobs.get(job_id)

            def remove_job(self, job_id):
                self._jobs.pop(job_id, None)

            def add_job(self, func, *args, id=None, **kwargs):
                self._jobs[id] = (func, args, kwargs)

        aps_async.AsyncIOScheduler = _DummyScheduler
        aps_bg.BackgroundScheduler = _DummyScheduler

        sys.modules["apscheduler"] = aps_mod
        sys.modules["apscheduler.schedulers"] = aps_sched
        sys.modules["apscheduler.schedulers.asyncio"] = aps_async
        sys.modules["apscheduler.schedulers.background"] = aps_bg

    if "requests" not in sys.modules and importlib.util.find_spec("requests") is None:
        sys.modules["requests"] = types.ModuleType("requests")

    if "Crypto" not in sys.modules and importlib.util.find_spec("Crypto") is None:
        crypto_mod = types.ModuleType("Crypto")
        cipher_mod = types.ModuleType("Crypto.Cipher")
        cipher_mod.AES = object
        util_mod = types.ModuleType("Crypto.Util")
        util_mod.Padding = object
        sys.modules["Crypto"] = crypto_mod
        sys.modules["Crypto.Cipher"] = cipher_mod
        sys.modules["Crypto.Util"] = util_mod

    if "numpy" not in sys.modules and importlib.util.find_spec("numpy") is None:
        np_mod = types.ModuleType("numpy")
        np_mod.median = lambda vals: statistics.median(vals)
        np_mod.mean = lambda vals: statistics.mean(vals)
        np_mod.std = lambda vals: statistics.pstdev(vals) if len(vals) > 1 else 0.0
        np_mod.percentile = lambda vals, q: sorted(vals)[min(len(vals) - 1, int(len(vals) * q / 100))]
        sys.modules["numpy"] = np_mod


def _import_commands():
    _install_optional_stubs()
    os.environ.setdefault("BOT_TOKEN", "test_bot_token")
    os.environ.setdefault("CHAT_ID", "-100123456789")
    os.environ.setdefault("OWNER_ID", "999999")
    from services.telegram.handlers import commands

    return commands


def _make_compound_ads(base_buy: float, base_sell: float, count: int = 60):
    ads = []
    for i in range(count):
        ads.append(
            {
                "price": base_buy + i * 0.5,
                "quantity": 500.0,
                "merchant_name": f"buyer_{i}",
                "merchant_id": f"mb_{i}",
                "side": "buy",
                "min": 10.0,
                "max": 1000.0,
                "advNo": f"buy_{i}",
            }
        )
        ads.append(
            {
                "price": base_sell + i * 0.5,
                "quantity": 500.0,
                "merchant_name": f"seller_{i}",
                "merchant_id": f"ms_{i}",
                "side": "sell",
                "min": 10.0,
                "max": 1000.0,
                "advNo": f"sell_{i}",
            }
        )
    return ads


class _FakeJobQueue:
    def __init__(self):
        self.jobs = []

    def get_jobs_by_name(self, name: str):
        return [j for j in self.jobs if j.name == name]

    def run_repeating(self, callback, interval, first=0, name=None):
        job = SimpleNamespace(
            callback=callback,
            interval=interval,
            first=first,
            name=name,
            removed=False,
        )
        job.schedule_removal = lambda: setattr(job, "removed", True)
        self.jobs.append(job)
        return job


def _make_update_and_context(user_id: int, chat_id: int, args=None, job_queue=None):
    bot = SimpleNamespace(send_message=AsyncMock())
    message = SimpleNamespace(reply_text=AsyncMock())
    update = SimpleNamespace(
        effective_user=SimpleNamespace(id=user_id),
        effective_chat=SimpleNamespace(id=chat_id),
        message=message,
    )
    context = SimpleNamespace(
        bot=bot,
        args=list(args or []),
        job_queue=job_queue if job_queue is not None else _FakeJobQueue(),
    )
    return update, context


def test_tasa_calculates_deep_median_and_formats_compound_pair(monkeypatch):
    commands = _import_commands()
    rw = RamWindow(window_seconds=300)
    now = datetime.now(timezone.utc)

    try:
        cop_ads = _make_compound_ads(base_buy=4000.0, base_sell=4020.0, count=60)
        ves_ads = _make_compound_ads(base_buy=40.0, base_sell=41.0, count=60)

        rw.append_snapshot("BINANCE_USDT-COP", cop_ads, timestamp=now)
        rw.append_snapshot("BINANCE_USDT-VES", ves_ads, timestamp=now)
        monkeypatch.setattr("core.ram_window.get_global", lambda: rw)

        # 1. Verificar cálculo exacto de mediana profunda (posiciones 40..59)
        data = pipeline.build_data_from_ram(CONFIG, curr_ex="BINANCE")
        assert data is not None
        expected_cop_buy = statistics.median([4000.0 + i * 0.5 for i in range(40, 60)])
        expected_cop_sell = statistics.median([4020.0 + i * 0.5 for i in range(40, 60)])
        assert data["COP"]["promedio_buy_tasa"] == expected_cop_buy
        assert data["COP"]["promedio_sell_tasa"] == expected_cop_sell
        assert "cop_ves_10pct" in data["tasas_remesas"]
        assert "ves_cop_5pct" in data["tasas_remesas"]

        # 2. Verificar handler /TASA de extremo a extremo sin excepciones
        update, context = _make_update_and_context(user_id=1001, chat_id=1001, args=["BINANCE"])
        asyncio.run(commands.cmd_tasa(update, context))

        assert context.bot.send_message.await_count == 1
        sent_kwargs = context.bot.send_message.await_args.kwargs
        assert sent_kwargs["chat_id"] == 1001
        assert "FASTMONEY — TASAS OFICIALES" in sent_kwargs["text"]
        assert "OPERACIONES COP → VES" in sent_kwargs["text"]
        assert "CAMBIO USD/COP" in sent_kwargs["text"]
        assert "(RAM)" in sent_kwargs["text"]
        assert "❌ Error" not in sent_kwargs["text"]
    finally:
        rw.detectors_pool.shutdown(wait=True)


def test_auto_on_activates_schedule_and_dispatches_tasa(monkeypatch):
    commands = _import_commands()
    rw = RamWindow(window_seconds=300)
    now = datetime.now(timezone.utc)

    try:
        rw.append_snapshot("BINANCE_USDT-COP", _make_compound_ads(4000.0, 4020.0, 60), timestamp=now)
        rw.append_snapshot("BINANCE_USDT-VES", _make_compound_ads(40.0, 41.0, 60), timestamp=now)
        monkeypatch.setattr("core.ram_window.get_global", lambda: rw)
        monkeypatch.setattr(commands, "OWNER_ID", "999999")
        monkeypatch.setattr(commands, "CHAT_ID", "-100987654")

        job_queue = _FakeJobQueue()
        update, context = _make_update_and_context(
            user_id=999999,
            chat_id=999999,
            args=["1800"],
            job_queue=job_queue,
        )

        # 1. Activar /auto_on
        asyncio.run(commands.cmd_auto_on(update, context))

        jobs = job_queue.get_jobs_by_name("auto_tasa")
        assert len(jobs) == 1
        assert jobs[0].interval == 1800
        assert jobs[0].first == 5

        confirm_kwargs = context.bot.send_message.await_args.kwargs
        assert confirm_kwargs["chat_id"] == 999999
        assert "ACTIVADOS cada 30 minuto(s)" in confirm_kwargs["text"]

        # 2. Disparar el envío programado y confirmar que llega a CHAT_ID sin errores
        context.bot.send_message.reset_mock()
        asyncio.run(jobs[0].callback(context))

        assert context.bot.send_message.await_count == 1
        dispatch_kwargs = context.bot.send_message.await_args.kwargs
        assert dispatch_kwargs["chat_id"] == "-100987654"
        assert "FASTMONEY — TASAS OFICIALES" in dispatch_kwargs["text"]
        assert "⚠️ Error" not in dispatch_kwargs["text"]
    finally:
        rw.detectors_pool.shutdown(wait=True)


def test_ia_returns_maintenance_when_api_key_missing_or_disabled(monkeypatch):
    commands = _import_commands()
    from services.ai.gemini_client import GeminiAnalyst, is_ai_enabled

    # 1. Sin GEMINI_API_KEY
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.setenv("AI_ENABLED", "true")
    assert is_ai_enabled() is False

    update, context = _make_update_and_context(user_id=2002, chat_id=2002, args=["analiza", "mercado"])
    asyncio.run(commands.cmd_ia(update, context))

    assert update.message.reply_text.await_count == 1
    reply_text = update.message.reply_text.await_args.args[0]
    assert "mantenimiento" in reply_text.lower()

    # 2. Con API Key presente pero AI_ENABLED=false
    monkeypatch.setenv("GEMINI_API_KEY", "fake-key")
    monkeypatch.setenv("AI_ENABLED", "false")
    assert is_ai_enabled() is False
    direct_reply = asyncio.run(GeminiAnalyst().ask({"system": "", "query": "hola"}))
    assert "mantenimiento" in direct_reply.lower()

