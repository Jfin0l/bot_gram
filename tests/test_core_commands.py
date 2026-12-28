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


def test_analyze_strategy_windows_synthetic_and_empty_db(tmp_path):
    """Verifica el analizador histórico en modo solo lectura con datos sintéticos y con BD vacía."""
    import json
    import sqlite3
    from scripts.analyze_strategy_windows import analyze_database, format_report

    # 1. BD vacía (sin tablas) -> no debe fallar
    empty_db = tmp_path / "empty.db"
    sqlite3.connect(empty_db).close()
    empty_report = analyze_database(empty_db, fiats=["COP", "VES"], days=30)
    assert empty_report["pairs"] == {}
    assert empty_report["bank_ranking"] == {}
    assert "No se encontraron registros" in format_report(empty_report)

    # 2. BD poblada con datos sintéticos (spread_analysis + raw_responses)
    synth_db = tmp_path / "synthetic_p2p.db"
    conn = sqlite3.connect(synth_db)
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE spread_analysis (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            pair TEXT NOT NULL,
            timestamp TEXT NOT NULL,
            avg_cost REAL,
            avg_revenue REAL,
            spread_pct REAL,
            details TEXT
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE raw_responses (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp_utc TEXT NOT NULL,
            exchange TEXT NOT NULL,
            fiat TEXT NOT NULL,
            trade_type TEXT NOT NULL,
            raw_json TEXT NOT NULL
        )
        """
    )

    now_utc = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    base_day = now_utc - timedelta(days=2)

    # Insertar 2 días de datos para BINANCE_USDT-COP:
    # - 14:00 UTC (09:00 UTC-5): spread bruto 0.50% -> neto 0.18% (bajo)
    # - 03:00 UTC (22:00 UTC-5): spread bruto 1.50% -> neto 1.18% (> 1.0% y > 0.8%)
    for d in range(2):
        ts_morning = (base_day + timedelta(days=d)).replace(hour=14)
        ts_night = (base_day + timedelta(days=d)).replace(hour=3)
        cur.execute(
            "INSERT INTO spread_analysis (pair, timestamp, avg_cost, avg_revenue, spread_pct, details) VALUES (?,?,?,?,?,?)",
            ("BINANCE_USDT-COP", ts_morning.isoformat(), 3500.0, 3482.5, 0.50, "morning"),
        )
        cur.execute(
            "INSERT INTO spread_analysis (pair, timestamp, avg_cost, avg_revenue, spread_pct, details) VALUES (?,?,?,?,?,?)",
            ("BINANCE_USDT-COP", ts_night.isoformat(), 3570.0, 3517.2, 1.50, "night"),
        )

    # Insertar raw_responses en 3 ventanas horarias distintas para ranking de bancos
    for h_offset in range(3):
        ts_raw = (base_day + timedelta(hours=h_offset)).isoformat()
        buy_payload = {
            "data": [
                {"adv": {"price": "3550", "tradeType": "BUY", "tradeMethods": [{"tradeMethodName": "Bancolombia S.A"}]}},
                {"adv": {"price": "3515", "tradeType": "BUY", "tradeMethods": [{"tradeMethodName": "Nequi"}]}},
            ]
        }
        sell_payload = {
            "data": [
                {"adv": {"price": "3500", "tradeType": "SELL", "tradeMethods": [{"tradeMethodName": "Bancolombia S.A"}]}},
                {"adv": {"price": "3500", "tradeType": "SELL", "tradeMethods": [{"tradeMethodName": "Nequi"}]}},
            ]
        }
        cur.execute(
            "INSERT INTO raw_responses (timestamp_utc, exchange, fiat, trade_type, raw_json) VALUES (?,?,?,?,?)",
            (ts_raw, "binance", "COP", "BUY", json.dumps(buy_payload)),
        )
        cur.execute(
            "INSERT INTO raw_responses (timestamp_utc, exchange, fiat, trade_type, raw_json) VALUES (?,?,?,?,?)",
            (ts_raw, "binance", "COP", "SELL", json.dumps(sell_payload)),
        )

    conn.commit()
    conn.close()

    report = analyze_database(synth_db, fiats=["COP", "VES"], days=30, min_bank_samples=2)
    assert "BINANCE_USDT-COP" in report["pairs"]
    cop = report["pairs"]["BINANCE_USDT-COP"]

    # 03:00 UTC == 22:00 UTC-5 debe ser la mejor franja horaria
    assert cop["best_hours"][0]["hour_utc_minus_5"] == 22
    assert cop["opportunities"]["gt_0_8_count"] == 2
    assert cop["opportunities"]["gt_1_0_count"] == 2
    assert cop["opportunities"]["avg_intraday_rebound_pct"] is not None
    assert cop["opportunities"]["avg_intraday_rebound_pct"] > 0

    # Bancolombia S.A (+1.43% bruto -> +1.11% neto) debe liderar sobre Nequi (+0.43% bruto -> +0.11% neto)
    banks = report["bank_ranking"]["BINANCE_USDT-COP"]
    assert len(banks) == 2
    assert banks[0]["bank"] == "Bancolombia S.A"
    assert banks[0]["avg_net_pct"] > banks[1]["avg_net_pct"]

    rendered = format_report(report)
    assert "HEATMAP HORARIO (UTC-5" in rendered
    assert "Bancolombia S.A" in rendered


def test_spread_menu_and_interactive_semana_callback(monkeypatch):
    """Regresión Sprint 6: botón interactivo de /spread semana ejecuta heatmap semanal y preserva Refrescar."""
    from types import SimpleNamespace
    import core.ram_window as ram_window_mod
    from core.ram_window import RamWindow
    from core import db as core_db, user_db as core_user_db
    from services.telegram.handlers import commands as cmd_mod

    class _FakeBot:
        def __init__(self):
            self.sent = []

        async def send_message(self, chat_id, text, **kwargs):
            self.sent.append({"chat_id": chat_id, "text": text, "kwargs": kwargs})

    class _FakeQuery:
        def __init__(self, data):
            self.data = data
            self.answered = False
            self.edited = []

        async def answer(self, *args, **kwargs):
            self.answered = True

        async def edit_message_text(self, text=None, **kwargs):
            self.edited.append({"text": text, "kwargs": kwargs})

    # 1. Verificar que menu_spread emite run_spread_semana (no run_spread_semanal)
    q_menu = _FakeQuery("menu_spread")
    upd_menu = SimpleNamespace(
        callback_query=q_menu,
        effective_chat=SimpleNamespace(id=12345),
        effective_user=SimpleNamespace(id=12345),
        message=None,
    )
    asyncio.run(cmd_mod.cb_menu_router(upd_menu, SimpleNamespace(args=[], bot=_FakeBot())))
    assert q_menu.answered is True
    callbacks = [btn.callback_data for row in q_menu.edited[0]["kwargs"]["reply_markup"].inline_keyboard for btn in row]
    assert "run_spread_semana" in callbacks
    assert "run_spread_semanal" not in callbacks

    # 2. Verificar ejecución interactiva tanto con run_spread_semana como con legacy run_spread_semanal
    ads = []
    for i in range(6):
        ads.append({"price": 4000.0 + i * 2, "quantity": 5000.0, "merchant_name": f"b{i}", "side": "buy", "payment_method": "Bancolombia", "id": f"b{i}"})
        ads.append({"price": 3950.0 - i * 2, "quantity": 5000.0, "merchant_name": f"s{i}", "side": "sell", "payment_method": "Bancolombia", "id": f"s{i}"})

    rw = RamWindow(window_seconds=3600)
    rw.append_snapshot("BINANCE_USDT-COP", ads, timestamp=datetime.now(timezone.utc))
    monkeypatch.setattr(ram_window_mod, "_GLOBAL_WINDOW", rw)
    monkeypatch.setattr("services.users.manager.check_daily_limits", lambda uid: (True, "VIP"))
    monkeypatch.setattr("services.users.manager.log_usage", lambda *a, **k: None)
    monkeypatch.setattr(core_user_db, "get_user_currency", lambda uid: "COP")
    monkeypatch.setattr(core_user_db, "get_user_exchange", lambda uid: "binance")
    monkeypatch.setattr("services.analytics.spread.get_user_operational_cost", lambda uid: 0.0)
    now_iso = datetime.now(timezone.utc).isoformat()
    monkeypatch.setattr(
        core_db,
        "fetch_spread_analysis",
        lambda pair, hours=24: [{"timestamp": now_iso, "value": 1.35, "cost": 4000.0, "revenue": 3946.0}],
    )

    for cb_data in ("run_spread_semana", "run_spread_semanal"):
        bot = _FakeBot()
        q = _FakeQuery(cb_data)
        upd = SimpleNamespace(
            callback_query=q,
            effective_chat=SimpleNamespace(id=12345),
            effective_user=SimpleNamespace(id=12345),
            message=None,
        )
        asyncio.run(cmd_mod.cb_run_command(upd, SimpleNamespace(args=[], bot=bot, application=None)))
        assert q.answered is True
        final_msg = bot.sent[-1]
        assert "MAPA DE SPREAD SEMANA" in final_msg["text"]
        assert "No hay suficientes anuncios activos con el método" not in final_msg["text"]
        assert final_msg["kwargs"]["reply_markup"].inline_keyboard[0][0].callback_data == cb_data

    # 3. Verificar /start y /help v5.0
    bot_v5 = _FakeBot()
    upd_v5 = SimpleNamespace(callback_query=None, effective_chat=SimpleNamespace(id=99999), effective_user=SimpleNamespace(id=99999), message=None)
    asyncio.run(cmd_mod.cmd_start(upd_v5, SimpleNamespace(args=[], bot=bot_v5)))
    assert any("FASTMONEY TERMINAL v5.0" in m["text"] for m in bot_v5.sent)

    bot_v5.sent.clear()
    asyncio.run(cmd_mod.cmd_help(upd_v5, SimpleNamespace(args=[], bot=bot_v5)))
    assert "v5.0" in bot_v5.sent[0]["text"]
    assert "OPERATIVA DIARIA" in bot_v5.sent[0]["text"]
    assert "ANÁLISIS AVANZADO" in bot_v5.sent[0]["text"]


def test_conditional_auto_spread_alert_threshold_and_tasa_compat(monkeypatch):
    """Verifica /auto spread > 0.9 15: silencio bajo umbral, alerta al superarlo y compatibilidad de /auto tasa 30."""
    from types import SimpleNamespace
    import core.ram_window as ram_window_mod
    from core.ram_window import RamWindow
    from core import user_db as core_user_db
    from services.users import autos as autos_mod
    from services.telegram.handlers import commands as cmd_mod

    class _FakeBot:
        def __init__(self):
            self.sent = []

        async def send_message(self, chat_id, text, **kwargs):
            self.sent.append({"chat_id": chat_id, "text": text, "kwargs": kwargs})

    class _FakeMsg:
        def __init__(self, text=""):
            self.text = text
            self.replies = []

        async def reply_html(self, text, **kwargs):
            self.replies.append(text)

        async def reply_text(self, text, **kwargs):
            self.replies.append(text)

    def _ads(sell_price, gross_pct):
        buy_price = sell_price * (1.0 + gross_pct / 100.0)
        out = []
        for i in range(5):
            out.append({"price": buy_price, "quantity": 5000.0, "merchant_name": f"mb{i}", "side": "buy", "id": f"mb{i}"})
            out.append({"price": sell_price, "quantity": 5000.0, "merchant_name": f"ms{i}", "side": "sell", "id": f"ms{i}"})
        return out

    monkeypatch.setattr(core_user_db, "get_user_currency", lambda uid: "COP")
    monkeypatch.setattr(core_user_db, "get_user_exchange", lambda uid: "binance")
    monkeypatch.setattr(core_user_db, "get_user_operational_cost", lambda uid: 0.0)
    monkeypatch.setenv("BINANCE_MAKER_FEE_PCT", "0.16")
    monkeypatch.setenv("BINANCE_TAKER_FEE_PCT", "0.16")
    monkeypatch.delenv("BINANCE_DEFAULT_FEE_PCT", raising=False)

    last_runs = []
    monkeypatch.setattr(core_user_db, "update_task_last_run", lambda tid: last_runs.append(tid))

    # 1. Spread bruto 1.10% - 0.32% comisiones = 0.78% <= 0.90% -> NO envía mensaje
    rw_low = RamWindow(window_seconds=3600)
    rw_low.append_snapshot("BINANCE_USDT-COP", _ads(4000.0, 1.10), timestamp=datetime.now(timezone.utc))
    monkeypatch.setattr(ram_window_mod, "_GLOBAL_WINDOW", rw_low)

    bot = _FakeBot()
    assert asyncio.run(autos_mod._run_scheduled_job(bot, "42", "spread", "> 0.9", 101)) is False
    assert bot.sent == []
    assert last_runs == []

    # 2. Spread bruto 1.40% - 0.32% comisiones = 1.08% > 0.90% -> SÍ envía mensaje
    rw_high = RamWindow(window_seconds=3600)
    rw_high.append_snapshot("BINANCE_USDT-COP", _ads(4000.0, 1.40), timestamp=datetime.now(timezone.utc))
    monkeypatch.setattr(ram_window_mod, "_GLOBAL_WINDOW", rw_high)

    assert asyncio.run(autos_mod._run_scheduled_job(bot, "42", "spread", "> 0.9", 101)) is True
    assert len(bot.sent) == 1
    assert "ALERTA INTELIGENTE DE SPREAD NETO" in bot.sent[0]["text"]
    assert "1.08%" in bot.sent[0]["text"]
    assert last_runs == [101]

    # 3. Registro de /auto spread > 0.9 15, /auto tasa 30 y listado en /my_autos
    monkeypatch.setattr("services.users.manager.check_daily_limits", lambda uid: (True, "VIP"))
    monkeypatch.setattr("services.users.manager.log_usage", lambda *a, **k: None)
    monkeypatch.setattr(core_user_db, "get_user_tier", lambda uid: "PRO")
    monkeypatch.setattr(autos_mod, "add_auto_job", lambda b, t: None)

    m1 = _FakeMsg("/auto spread > 0.9 15")
    asyncio.run(cmd_mod.cmd_auto(
        SimpleNamespace(message=m1, effective_chat=SimpleNamespace(id=777), effective_user=SimpleNamespace(id=777)),
        SimpleNamespace(args=["spread", ">", "0.9", "15"], bot=bot, application=None),
    ))
    assert "Alerta condicional creada" in m1.replies[-1]

    m2 = _FakeMsg("/auto tasa 30")
    asyncio.run(cmd_mod.cmd_auto(
        SimpleNamespace(message=m2, effective_chat=SimpleNamespace(id=777), effective_user=SimpleNamespace(id=777)),
        SimpleNamespace(args=["tasa", "30"], bot=bot, application=None),
    ))
    assert "Automatización creada" in m2.replies[-1]

    m3 = _FakeMsg("/my_autos")
    asyncio.run(cmd_mod.cmd_my_autos(
        SimpleNamespace(message=m3, effective_chat=SimpleNamespace(id=777), effective_user=SimpleNamespace(id=777)),
        SimpleNamespace(args=[], bot=bot, application=None),
    ))
    assert "Alerta Condicional" in m3.replies[-1]
    assert "Reporte Periódico" in m3.replies[-1]
    assert "/tasa" in m3.replies[-1]


def test_ai_prompt_enforces_binance_fees_and_rotation_priority(monkeypatch):
    """Verifica que el system prompt de /ia nunca asuma 0.0% en Binance y respete AI_ENABLED=false."""
    from services.ai.builder import AIContextBuilder
    from services.ai.orchestrator import AIEngine

    monkeypatch.setattr("services.ai.builder.get_user_exchange", lambda uid: "binance")
    monkeypatch.setenv("BINANCE_MAKER_FEE_PCT", "0.16")
    monkeypatch.setenv("BINANCE_TAKER_FEE_PCT", "0.16")
    monkeypatch.delenv("BINANCE_DEFAULT_FEE_PCT", raising=False)

    payload = AIContextBuilder.build_payload("¿Es rentable operar ahora en Binance?", "555", cost=0.0)
    sys_prompt = payload["system"]
    assert "0.32%" in sys_prompt
    assert "Costo Operativo Efectivo a descontar: 0.32%" in sys_prompt
    assert "rotación" in sys_prompt.lower()
    assert "inventario" in sys_prompt.lower()

    monkeypatch.setenv("AI_ENABLED", "false")
    answer, intent, is_complex = asyncio.run(AIEngine.process_query("¿Compro ahora?", "555", 0.0))
    assert intent == "ai_disabled"
    assert is_complex is False
    assert "mantenimiento" in answer.lower()


def test_worker_internal_pulse_authenticates_with_api_key(monkeypatch):
    """Verifica que el pulso interno del worker hacia /api/v3/pulse/internal funciona con API_KEY activa."""
    from fastapi.testclient import TestClient
    from api.main import create_app
    from api.middleware import reset_rate_limits
    from scripts.run_worker import get_internal_pulse_headers

    monkeypatch.setenv("API_KEY", "live-beta-secret-999")
    monkeypatch.delenv("INTERNAL_API_KEY", raising=False)
    reset_rate_limits()

    # 1. El helper del worker debe enviar X-API-Key tomada de API_KEY
    worker_headers = get_internal_pulse_headers()
    assert worker_headers == {"X-API-Key": "live-beta-secret-999"}

    app = create_app()
    client = TestClient(app)

    payload = {
        "status": "pulse_ok",
        "type": "market_update",
        "pair": "USDT-COP",
        "exchange": "BINANCE",
        "mpi": {"score": 52, "state": "COMPETITIVO"},
        "flow": {"total_rotated": {"buy": 12000, "sell": 9500}, "delta_surplus": 2500},
        "buy_depth": [{"price": 4020.0, "volume": 5000.0, "merchant": "M1", "id": "b1"}],
        "market_depth": [{"price": 3970.0, "volume": 5000.0, "merchant": "M2", "id": "s1"}],
        "walls": [],
        "merchants": [],
    }

    # 2. Push autenticado con X-API-Key (incluso simulando IP externa) debe triunfar
    r_push = client.post(
        "/api/v3/pulse/internal",
        json=payload,
        headers={**worker_headers, "X-Forwarded-For": "203.0.113.55"},
    )
    assert r_push.status_code == 200
    assert r_push.json()["status"] == "ok"

    # 3. Tráfico externo sin X-API-Key sigue bloqueado (401)
    r_unauth = client.post(
        "/api/v3/pulse/internal",
        json=payload,
        headers={"X-Forwarded-For": "203.0.113.55"},
    )
    assert r_unauth.status_code == 401

    # 4. Verificar que /api/v3/pulse refleja el estado empujado por el worker
    r_get = client.get(
        "/api/v3/pulse?pair=USDT-COP&exchange=BINANCE",
        headers={"X-API-Key": "live-beta-secret-999"},
    )
    assert r_get.status_code == 200
    body = r_get.json()
    assert body["mpi"]["score"] == 52
    assert len(body["buy_depth"]) == 1
    assert len(body["market_depth"]) == 1


def test_web_command_token_auth_and_beta_usage_telemetry(monkeypatch):
    """Sprint 9: /web genera enlace personal con web_token, autentica API y /user reporta uso Telegram + Web."""
    from fastapi.testclient import TestClient
    from api.main import create_app
    from api.middleware import reset_rate_limits
    from core import user_db
    from services.analytics.usage import generate_cso_report

    commands = _import_commands()
    monkeypatch.setenv("WEB_PUBLIC_URL", "https://dashboard.fastmoney.bot/")
    monkeypatch.setenv("API_KEY", "master-key-xyz")
    monkeypatch.setenv("API_RATE_LIMIT_PER_MIN", "100")
    monkeypatch.setattr(commands, "OWNER_ID", "999999")
    reset_rate_limits()

    # 1. Ejecutar /web para un usuario nuevo -> genera token y enlace directo
    update, context = _make_update_and_context(user_id=777001, chat_id=777001)
    asyncio.run(commands.cmd_web(update, context))

    assert context.bot.send_message.await_count == 1
    sent_text = context.bot.send_message.await_args.kwargs["text"]
    token = user_db.get_web_token("777001")
    assert token is not None and token.startswith("fm_")
    assert f"https://dashboard.fastmoney.bot/?token={token}" in sent_text
    assert "otro dispositivo" in sent_text.lower()

    # 2. Verificar botón /web en el menú principal (/start)
    upd_start, ctx_start = _make_update_and_context(user_id=777001, chat_id=777001)
    asyncio.run(commands.cmd_start(upd_start, ctx_start))
    markup = ctx_start.bot.send_message.await_args_list[0].kwargs["reply_markup"]
    start_callbacks = [btn.callback_data for row in markup.inline_keyboard for btn in row]
    assert "run_web" in start_callbacks

    # 3. Usar ese web_token contra la API y confirmar registro vinculado al telegram_id
    app = create_app()
    client = TestClient(app)
    r_pulse = client.get(
        "/api/v3/pulse?pair=USDT-COP&exchange=BINANCE",
        headers={"X-API-Key": token},
    )
    assert r_pulse.status_code == 200
    r_meta = client.get(
        "/api/v3/system/pulse-meta",
        headers={"X-API-Key": token},
    )
    assert r_meta.status_code == 200

    # Registrar también un comando adicional de Telegram para el mismo usuario
    user_db.log_usage("777001", "/spread", "SUCCESS", 0.12)

    # 4. Verificar telemetría en /user (resumen global y detalle por usuario)
    summary_report = generate_cso_report(mode="user", target_id=None)
    assert "ACTIVIDAD DE USUARIOS BETA" in summary_report
    assert "777001" in summary_report
    assert "/spread" in summary_report
    assert "/api/v3/pulse" in summary_report

    detail_report = generate_cso_report(mode="user", target_id="777001")
    assert "Comandos Telegram: <b>2</b>" in detail_report  # /web + /spread
    assert "Consultas Web: <b>2</b>" in detail_report
    assert "/api/v3/pulse" in detail_report

    # 5. Invocar /user sin argumentos como OWNER_ID debe entregar el resumen beta
    upd_admin, ctx_admin = _make_update_and_context(user_id=999999, chat_id=999999)
    upd_admin.message.text = "/user"
    asyncio.run(commands.cmd_cso(upd_admin, ctx_admin))
    admin_msgs = [call.kwargs["text"] for call in ctx_admin.bot.send_message.await_args_list]
    assert any("ACTIVIDAD DE USUARIOS BETA" in m for m in admin_msgs)

    # 6. Rotar token con /web rotar invalida el token anterior
    upd_rot, ctx_rot = _make_update_and_context(user_id=777001, chat_id=777001, args=["rotar"])
    asyncio.run(commands.cmd_web(upd_rot, ctx_rot))
    new_token = user_db.get_web_token("777001")
    assert new_token != token
    assert client.get("/api/v3/system/pulse-meta", headers={"X-API-Key": token}).status_code == 401
    assert client.get("/api/v3/system/pulse-meta", headers={"X-API-Key": new_token}).status_code == 200


