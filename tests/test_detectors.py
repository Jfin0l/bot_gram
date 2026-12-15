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
