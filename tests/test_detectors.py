from datetime import datetime, timezone

from core import db
from core.ram_window import RamWindow


def make_ads(n_per_side: int = 100, price_start: float = 100.0, spread: float = 10.0):
    ads = []
    for i in range(n_per_side):
        ads.append({
            'price': price_start + i * 0.01,
            'quantity': 1.0,
            'merchant_name': f'merchant_buy_{i}',
            'side': 'buy',
            'min': 1,
            'max': 1000,
            'advNo': f'b{i}',
        })
        ads.append({
            'price': price_start + spread + i * 0.01,
            'quantity': 1.0,
            'merchant_name': f'merchant_sell_{i}',
            'side': 'sell',
            'min': 1,
            'max': 1000,
            'advNo': f's{i}',
        })
    return ads


def test_detectors_smoke(tmp_path, monkeypatch):
    test_db_path = tmp_path / "test_p2p.db"
    monkeypatch.setattr(db, "DB_PATH", test_db_path)
    db._ensure_db()

    rw = RamWindow(window_seconds=60)
    try:
        ads = make_ads(100)
        rw.append_snapshot('COP-VES', ads, timestamp=datetime.now(timezone.utc))

        # import detectors lazily so tests only fail on real errors
        from core.detectors.volatility import detect_volatility
        from core.detectors.liquidity import detect_liquidity
        from core.detectors.merchant import detect_merchant_activity

        v = detect_volatility(rw, 'COP-VES')
        assert v is None or isinstance(v, dict)
        l = detect_liquidity(rw, 'COP-VES')
        assert l is None or isinstance(l, dict)
        m = detect_merchant_activity(rw, 'COP-VES', latest_snapshot=rw.snapshots[-1])
        assert m is None or isinstance(m, dict)
    finally:
        rw.detectors_pool.shutdown(wait=True)


def test_mpi_depth_resilience_vs_varies_with_orderbook(monkeypatch):
    """Verifica que el pilar Vs del MPI calcula slippage real y no queda fijo en 0.50."""
    from services.analytics.microstructure import calculate_mpi

    rw = RamWindow(window_seconds=300)
    rw._run_detectors = lambda *a, **k: None
    now = datetime.now(timezone.utc)
    monkeypatch.setattr("services.analytics.microstructure.get_global", lambda: rw)

    try:
        # 1. Libro profundo y apretado (slippage ~0% para 10k USDT -> Vs cercano a 1.0)
        deep_ads = [
            {"price": 4000.0, "quantity": 15000.0, "merchant_name": "m_buy", "side": "buy", "advNo": "db1"},
            {"price": 3995.0, "quantity": 15000.0, "merchant_name": "m_sell_1", "side": "sell", "advNo": "ds1"},
            {"price": 3994.0, "quantity": 15000.0, "merchant_name": "m_sell_2", "side": "sell", "advNo": "ds2"},
        ]
        rw.append_snapshot("BINANCE_USDT-COP", deep_ads, timestamp=now)
        mpi_deep = calculate_mpi("BINANCE_USDT-COP")
        vs_deep = mpi_deep["factors"]["depth"]

        # 2. Libro con slippage moderado (~1.0% para 10k USDT -> Vs intermedio ~0.50? usamos ~0.6% -> Vs ~0.70)
        moderate_ads = [
            {"price": 4000.0, "quantity": 10000.0, "merchant_name": "m_buy", "side": "buy", "advNo": "mb1"},
            {"price": 3990.0, "quantity": 5000.0, "merchant_name": "m_sell_1", "side": "sell", "advNo": "ms1"},
            {"price": 3942.0, "quantity": 10000.0, "merchant_name": "m_sell_2", "side": "sell", "advNo": "ms2"},
        ]
        rw.append_snapshot("BINANCE_USDT-VES", moderate_ads, timestamp=now)
        mpi_moderate = calculate_mpi("BINANCE_USDT-VES")
        vs_moderate = mpi_moderate["factors"]["depth"]

        # 3. Libro ilíquido (<10k USDT totales -> Vs = 0.0)
        thin_ads = [
            {"price": 4000.0, "quantity": 500.0, "merchant_name": "m_buy", "side": "buy", "advNo": "tb1"},
            {"price": 3990.0, "quantity": 500.0, "merchant_name": "m_sell", "side": "sell", "advNo": "ts1"},
        ]
        rw.append_snapshot("BYBIT_USDT-COP", thin_ads, timestamp=now)
        mpi_thin = calculate_mpi("BYBIT_USDT-COP")
        vs_thin = mpi_thin["factors"]["depth"]

        assert vs_deep > 0.95
        assert 0.55 < vs_moderate < 0.85
        assert vs_thin == 0.0
        assert vs_deep > vs_moderate > vs_thin
    finally:
        rw.detectors_pool.shutdown(wait=True)


def test_prune_old_records_removes_expired_history_and_preserves_protected_tables():
    """Verifica que prune_old_records(days=15) borre histórico viejo, conserve datos recientes y proteja usuarios/agregados."""
    from datetime import timedelta
    import pytest

    now = datetime.now(timezone.utc)
    old_ts = (now - timedelta(days=20)).isoformat()
    recent_ts = (now - timedelta(days=2)).isoformat()

    conn = db.get_db_connection()
    cur = conn.cursor()
    try:
        # Insertar histórico viejo (20 días) y reciente (2 días) en tablas podables
        cur.execute(
            "INSERT INTO raw_responses (timestamp_utc, exchange, fiat, trade_type, raw_json) VALUES (?,?,?,?,?)",
            (old_ts, "binance", "COP", "BUY", "{}"),
        )
        cur.execute(
            "INSERT INTO raw_responses (timestamp_utc, exchange, fiat, trade_type, raw_json) VALUES (?,?,?,?,?)",
            (recent_ts, "binance", "COP", "BUY", "{}"),
        )
        cur.execute(
            "INSERT INTO snapshots (timestamp_utc, pair, rows_fetched) VALUES (?,?,?)",
            (old_ts, "BINANCE_USDT-COP", 100),
        )
        cur.execute(
            "INSERT INTO snapshots (timestamp_utc, pair, rows_fetched) VALUES (?,?,?)",
            (recent_ts, "BINANCE_USDT-COP", 100),
        )
        cur.execute(
            "INSERT INTO ad_lifecycle (ad_id, merchant_id, pair, side, first_seen, last_seen) VALUES (?,?,?,?,?,?)",
            ("old_ad", "m1", "BINANCE_USDT-COP", "buy", old_ts, old_ts),
        )
        cur.execute(
            "INSERT INTO ad_lifecycle (ad_id, merchant_id, pair, side, first_seen, last_seen) VALUES (?,?,?,?,?,?)",
            ("new_ad", "m1", "BINANCE_USDT-COP", "buy", recent_ts, recent_ts),
        )
        cur.execute(
            "INSERT INTO ad_behavior_history (ad_id, price, volume, position, timestamp) VALUES (?,?,?,?,?)",
            ("old_ad", 3500.0, 500.0, 1, old_ts),
        )
        cur.execute(
            "INSERT INTO ad_behavior_history (ad_id, price, volume, position, timestamp) VALUES (?,?,?,?,?)",
            ("new_ad", 3500.0, 500.0, 1, recent_ts),
        )
        cur.execute(
            "INSERT INTO merchant_history (merchant_id, merchant_name, pair, side, price, position, volume, timestamp) VALUES (?,?,?,?,?,?,?,?)",
            ("m1", "Trader1", "BINANCE_USDT-COP", "buy", 3500.0, 1, 500.0, old_ts),
        )
        cur.execute(
            "INSERT INTO merchant_history (merchant_id, merchant_name, pair, side, price, position, volume, timestamp) VALUES (?,?,?,?,?,?,?,?)",
            ("m1", "Trader1", "BINANCE_USDT-COP", "buy", 3500.0, 1, 500.0, recent_ts),
        )
        cur.execute(
            "INSERT INTO events (event_type, pair, timestamp, severity, details) VALUES (?,?,?,?,?)",
            ("volatility", "BINANCE_USDT-COP", old_ts, 1, "{}"),
        )
        cur.execute(
            "INSERT INTO events (event_type, pair, timestamp, severity, details) VALUES (?,?,?,?,?)",
            ("volatility", "BINANCE_USDT-COP", recent_ts, 1, "{}"),
        )
        cur.execute(
            "INSERT INTO market_metrics_history (pair, metric_name, value, timestamp) VALUES (?,?,?,?)",
            ("BINANCE_USDT-COP", "avg_spread_top50", 0.5, old_ts),
        )
        cur.execute(
            "INSERT INTO market_metrics_history (pair, metric_name, value, timestamp) VALUES (?,?,?,?)",
            ("BINANCE_USDT-COP", "avg_spread_top50", 0.6, recent_ts),
        )
        cur.execute(
            "INSERT INTO spread_analysis (pair, timestamp, spread_pct) VALUES (?,?,?)",
            ("BINANCE_USDT-COP", old_ts, 0.5),
        )
        cur.execute(
            "INSERT INTO spread_analysis (pair, timestamp, spread_pct) VALUES (?,?,?)",
            ("BINANCE_USDT-COP", recent_ts, 0.6),
        )

        # Insertar registros protegidos (usuarios, alertas /auto y estadísticas agregadas)
        cur.execute(
            "INSERT INTO user_preferences (user_id, currency, exchange, tier) VALUES (?,?,?,?)",
            ("u_keep", "COP", "binance", "PRO"),
        )
        cur.execute(
            "INSERT INTO scheduled_tasks (user_id, command, options, interval_minutes, created_at) VALUES (?,?,?,?,?)",
            ("u_keep", "spread", "COP", 60, old_ts),
        )
        cur.execute(
            "INSERT INTO aggregated_prices (pair, bucket_start, avg_price) VALUES (?,?,?)",
            ("BINANCE_USDT-COP", old_ts, 3500.0),
        )
        cur.execute(
            "INSERT INTO merchant_stats (merchant, pair, side, volume_usdt, avg_price, ad_count, hour, date) VALUES (?,?,?,?,?,?,?,?)",
            ("Trader1", "BINANCE_USDT-COP", "buy", 10000.0, 3500.0, 5, 10, "2026-01-01"),
        )
        cur.execute(
            "INSERT INTO merchant_registry (merchant_id, nickname, last_seen) VALUES (?,?,?)",
            ("m1", "Trader1", old_ts),
        )
    finally:
        cur.close()

    result = db.prune_old_records(days=15, run_vacuum=True)

    assert result["total_deleted"] == 8
    assert result["vacuum"] in ("vacuum", "incremental_vacuum")

    cur = db.get_db_connection().cursor()
    try:
        for tbl in (
            "raw_responses",
            "snapshots",
            "ad_lifecycle",
            "ad_behavior_history",
            "merchant_history",
            "events",
            "market_metrics_history",
            "spread_analysis",
        ):
            cur.execute(f"SELECT COUNT(*) FROM {tbl}")
            assert cur.fetchone()[0] == 1, f"Se esperaba 1 registro reciente intacto en {tbl}"

        for protected_tbl in (
            "user_preferences",
            "scheduled_tasks",
            "aggregated_prices",
            "merchant_stats",
            "merchant_registry",
        ):
            cur.execute(f"SELECT COUNT(*) FROM {protected_tbl}")
            assert cur.fetchone()[0] == 1, f"Tabla protegida alterada: {protected_tbl}"
    finally:
        cur.close()

    with pytest.raises(ValueError):
        db.prune_old_records(days=0)


def test_worker_daily_db_pruning_job_registered(monkeypatch):
    """Verifica que el scheduler registra la poda diaria (24h, 7 días, run_vacuum=False) con WAL checkpoint."""
    from datetime import timedelta
    from core import db
    from core.app_config import CONFIG
    from core.scheduler import start_scheduler

    called = {}

    def fake_prune(days=7, run_vacuum=False):
        called["days"] = days
        called["run_vacuum"] = run_vacuum
        return {
            "days": days,
            "deleted": {},
            "total_deleted": 0,
            "wal_checkpoint": (0, 0, 0),
            "vacuum": "skipped",
        }

    monkeypatch.setattr(db, "prune_old_records", fake_prune)

    sched = start_scheduler(CONFIG, fetch_interval=300, snapshot_interval=600, prune_interval_hours=24, prune_days=7)
    try:
        job = sched.get_job("db_pruning_job")
        assert job is not None, "El job de mantenimiento diario 'db_pruning_job' debe estar registrado"
        assert job.trigger.interval == timedelta(hours=24)

        result = job.func()
        assert called == {"days": 7, "run_vacuum": False}
        assert result["wal_checkpoint"] == (0, 0, 0)
        assert result["vacuum"] == "skipped"
    finally:
        sched.shutdown(wait=False)


def test_prune_old_records_runs_wal_checkpoint_without_vacuum():
    """Verifica que prune_old_records(days=7, run_vacuum=False) ejecuta PRAGMA wal_checkpoint(TRUNCATE)."""
    from core import db

    db.init_db()
    result = db.prune_old_records(days=7, run_vacuum=False)
    assert result["days"] == 7
    assert result["vacuum"] == "skipped"
    assert result["wal_checkpoint"] is not None
