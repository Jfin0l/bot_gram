from fastapi.testclient import TestClient

from api.main import create_app
from api.middleware import reset_rate_limits


def test_health_and_static_are_public_without_api_key(monkeypatch):
    monkeypatch.setenv("API_KEY", "beta-secret-key-123")
    monkeypatch.setenv("CORS_ALLOWED_ORIGINS", "https://dashboard.fastmoney.bot")
    reset_rate_limits()

    app = create_app()
    client = TestClient(app)

    r_health = client.get("/health")
    assert r_health.status_code == 200
    assert r_health.json()["status"] == "ok"

    r_root = client.get("/")
    assert r_root.status_code == 200


def test_api_endpoints_require_valid_x_api_key(monkeypatch):
    monkeypatch.setenv("API_KEY", "beta-secret-key-123")
    monkeypatch.setenv("INTERNAL_API_KEY", "internal-worker-key")
    monkeypatch.setenv("API_RATE_LIMIT_PER_MIN", "100")
    reset_rate_limits()

    app = create_app()
    client = TestClient(app)

    protected_urls = [
        "/api/v3/pulse?pair=USDT-COP&exchange=BINANCE",
        "/api/v3/strategy?pair=USDT-COP&exchange=BINANCE&target_spread=1.0&op_cost=0.5",
        "/api/v3/analytics/regime?pair=USDT-COP&exchange=BINANCE",
        "/api/v3/system/pulse-meta",
    ]

    for url in protected_urls:
        assert client.get(url).status_code == 401, f"{url} debe rechazar sin X-API-Key"
        assert client.get(url, headers={"X-API-Key": "wrong-key"}).status_code == 401
        ok_resp = client.get(url, headers={"X-API-Key": "beta-secret-key-123"})
        assert ok_resp.status_code == 200, f"{url} debe responder 200 con X-API-Key válida"


def test_cors_policy_respects_env_origins(monkeypatch):
    monkeypatch.setenv("API_KEY", "beta-secret-key-123")
    monkeypatch.setenv("CORS_ALLOWED_ORIGINS", "https://app.fastmoney.bot,http://localhost:5173")
    reset_rate_limits()

    app = create_app()
    client = TestClient(app)

    r_opt = client.options(
        "/api/v3/pulse",
        headers={
            "Origin": "https://app.fastmoney.bot",
            "Access-Control-Request-Method": "GET",
            "Access-Control-Request-Headers": "X-API-Key",
        },
    )
    assert r_opt.status_code == 200
    assert r_opt.headers.get("access-control-allow-origin") == "https://app.fastmoney.bot"

    r_bad = client.get(
        "/api/v3/pulse",
        headers={
            "Origin": "https://evil.example.com",
            "X-API-Key": "beta-secret-key-123",
        },
    )
    assert r_bad.status_code == 200
    assert r_bad.headers.get("access-control-allow-origin") is None


def test_ip_rate_limit_blocks_excessive_requests(monkeypatch):
    monkeypatch.setenv("API_KEY", "beta-secret-key-123")
    monkeypatch.setenv("API_RATE_LIMIT_PER_MIN", "3")
    reset_rate_limits()

    app = create_app()
    client = TestClient(app)
    headers = {"X-API-Key": "beta-secret-key-123", "X-Forwarded-For": "203.0.113.10"}

    for _ in range(3):
        r = client.get("/api/v3/system/pulse-meta", headers=headers)
        assert r.status_code == 200

    r_limited = client.get("/api/v3/system/pulse-meta", headers=headers)
    assert r_limited.status_code == 429
    assert "retry-after" in r_limited.headers

    r_other_ip = client.get(
        "/api/v3/system/pulse-meta",
        headers={"X-API-Key": "beta-secret-key-123", "X-Forwarded-For": "203.0.113.11"},
    )
    assert r_other_ip.status_code == 200


def test_personal_web_token_auth_rotation_and_usage_logging(monkeypatch):
    from core import user_db

    monkeypatch.setenv("API_KEY", "master-secret-key-999")
    monkeypatch.setenv("API_RATE_LIMIT_PER_MIN", "100")
    reset_rate_limits()

    telegram_id = "555000111"
    token_v1 = user_db.get_or_create_web_token(telegram_id)
    assert token_v1.startswith("fm_")
    assert user_db.get_or_create_web_token(telegram_id) == token_v1
    assert user_db.validate_web_token(token_v1) == telegram_id

    app = create_app()
    client = TestClient(app)

    # 1. El token personal autentica endpoints protegidos y registra uso vinculado al telegram_id
    r_ok = client.get(
        "/api/v3/pulse?pair=USDT-COP&exchange=BINANCE",
        headers={"X-API-Key": token_v1},
    )
    assert r_ok.status_code == 200

    conn = user_db.get_db_connection()
    cur = conn.cursor()
    cur.execute(
        "SELECT user_id, command, result FROM bot_usage_logs WHERE user_id = ? AND command = ?",
        (telegram_id, "WEB:/api/v3/pulse"),
    )
    rows = cur.fetchall()
    assert len(rows) == 1
    assert rows[0] == (telegram_id, "WEB:/api/v3/pulse", "WEB_OK")

    # 2. Rotar token invalida el anterior y habilita el nuevo
    token_v2 = user_db.rotate_web_token(telegram_id)
    assert token_v2 != token_v1
    assert user_db.validate_web_token(token_v1) is None
    assert user_db.validate_web_token(token_v2) == telegram_id

    assert client.get("/api/v3/system/pulse-meta", headers={"X-API-Key": token_v1}).status_code == 401
    assert client.get("/api/v3/system/pulse-meta", headers={"X-API-Key": token_v2}).status_code == 200

    # 3. Usuario en blacklist no puede autenticarse con su web_token
    user_db.set_blacklist_status(telegram_id, True, "test ban")
    assert user_db.validate_web_token(token_v2) is None
    assert client.get("/api/v3/system/pulse-meta", headers={"X-API-Key": token_v2}).status_code == 401


def test_web_usage_logging_is_throttled_per_user_and_endpoint_and_pruned(monkeypatch):
    from datetime import datetime, timedelta, timezone
    from core import db, user_db

    monkeypatch.setenv("API_KEY", "master-secret-key-999")
    monkeypatch.setenv("API_RATE_LIMIT_PER_MIN", "100")
    reset_rate_limits()

    telegram_id = "555000222"
    token = user_db.get_or_create_web_token(telegram_id)

    app = create_app()
    client = TestClient(app)

    # Dos peticiones seguidas al mismo endpoint con el mismo web_token -> solo 1 registro en 5 min
    r1 = client.get("/api/v3/pulse?pair=USDT-COP&exchange=BINANCE", headers={"X-API-Key": token})
    r2 = client.get("/api/v3/pulse?pair=USDT-COP&exchange=BINANCE", headers={"X-API-Key": token})
    assert r1.status_code == 200
    assert r2.status_code == 200

    # Petición a otro endpoint distinta sí registra su propio evento (y su repetición se atenúa)
    r3 = client.get("/api/v3/system/pulse-meta", headers={"X-API-Key": token})
    r4 = client.get("/api/v3/system/pulse-meta", headers={"X-API-Key": token})
    assert r3.status_code == 200
    assert r4.status_code == 200

    conn = user_db.get_db_connection()
    cur = conn.cursor()
    cur.execute(
        "SELECT command, COUNT(*) FROM bot_usage_logs WHERE user_id = ? GROUP BY command",
        (telegram_id,),
    )
    counts = dict(cur.fetchall())
    assert counts == {
        "WEB:/api/v3/pulse": 1,
        "WEB:/api/v3/system/pulse-meta": 1,
    }

    # Verificar que prune_old_records(days=7) poda bot_usage_logs antiguos y conserva recientes
    old_ts = (datetime.now(timezone.utc) - timedelta(days=10)).isoformat()
    cur.execute(
        "INSERT INTO bot_usage_logs (user_id, timestamp, command, result, response_time, details) VALUES (?,?,?,?,?,?)",
        (telegram_id, old_ts, "WEB:/api/v3/pulse", "WEB_OK", 0.01, None),
    )
    conn.commit()

    prune_res = db.prune_old_records(days=7, run_vacuum=False)
    assert prune_res["deleted"].get("bot_usage_logs") == 1

    cur.execute("SELECT COUNT(*) FROM bot_usage_logs WHERE user_id = ?", (telegram_id,))
    assert cur.fetchone()[0] == 2


def test_viz_endpoint_all_modes_and_ram_ttl_cache(monkeypatch):
    from datetime import datetime, timezone
    from core import db
    from core.ram_window import RamWindow
    from api.routers.commands_viz import clear_viz_cache

    monkeypatch.setenv("API_KEY", "viz-secret-key")
    monkeypatch.setenv("API_RATE_LIMIT_PER_MIN", "100")
    reset_rate_limits()
    clear_viz_cache()

    rw = RamWindow(window_seconds=3600)
    now = datetime.now(timezone.utc)
    try:
        # Poblar RAM para BINANCE y BYBIT
        binance_ads = [
            {"price": 4020.0 + i, "quantity": 1000.0 if i != 2 else 35000.0, "merchant_name": f"B_{i}", "side": "buy", "min": 10, "max": 1000, "advNo": f"bb{i}"}
            for i in range(6)
        ] + [
            {"price": 3970.0 - i, "quantity": 1200.0, "merchant_name": f"S_{i}", "side": "sell", "min": 10, "max": 1000, "advNo": f"bs{i}"}
            for i in range(6)
        ]
        bybit_ads = [
            {"price": 4035.0 + i, "quantity": 1500.0, "merchant_name": f"YB_{i}", "side": "buy", "min": 10, "max": 1000, "advNo": f"yb{i}"}
            for i in range(6)
        ] + [
            {"price": 3980.0 - i, "quantity": 1500.0, "merchant_name": f"YS_{i}", "side": "sell", "min": 10, "max": 1000, "advNo": f"ys{i}"}
            for i in range(6)
        ]
        rw.append_snapshot("BINANCE_USDT-COP", binance_ads, timestamp=now)
        rw.append_snapshot("BYBIT_USDT-COP", bybit_ads, timestamp=now)

        # Inyectar flujo en RamWindow
        rw.flow_history.setdefault("BINANCE_USDT-COP", []).append((now, "sell", "top5", 5000.0))
        rw.flow_history["BINANCE_USDT-COP"].append((now, "buy", "top5", 3200.0))

        monkeypatch.setattr("api.routers.commands_viz.get_global", lambda: rw)

        # Poblar spread_analysis en DB temporal
        conn = db.get_db_connection()
        cur = conn.cursor()
        cur.execute(
            "INSERT INTO spread_analysis (pair, timestamp, avg_cost, avg_revenue, spread_pct, details) VALUES (?,?,?,?,?,?)",
            ("BINANCE_USDT-COP", now.isoformat(), 4020.0, 3970.0, 1.25, "test"),
        )
        conn.commit()

        app = create_app()
        client = TestClient(app)
        headers = {"X-API-Key": "viz-secret-key"}

        # 0. Requiere X-API-Key y valida comando
        assert client.get("/api/v3/viz?command=spread").status_code == 401
        assert client.get("/api/v3/viz?command=invalid", headers=headers).status_code == 400

        # 1. /spread + caché TTL 300s (miss -> hit)
        r_sp1 = client.get("/api/v3/viz?command=spread&pair=USDT-COP&exchange=BINANCE&period=7d", headers=headers)
        assert r_sp1.status_code == 200
        d_sp1 = r_sp1.json()
        assert d_sp1["has_data"] is True
        assert d_sp1["cache"] == {"hit": False, "ttl_seconds": 300}
        assert len(d_sp1["matrix"]) == 7
        assert d_sp1["best_window"] is not None

        r_sp2 = client.get("/api/v3/viz?command=spread&pair=USDT-COP&exchange=BINANCE&period=7d", headers=headers)
        assert r_sp2.status_code == 200
        assert r_sp2.json()["cache"] == {"hit": True, "ttl_seconds": 300}

        # 2. /depth + muros + caché TTL 60s
        r_dp1 = client.get("/api/v3/viz?command=depth&pair=USDT-COP&exchange=BINANCE", headers=headers)
        assert r_dp1.status_code == 200
        d_dp1 = r_dp1.json()
        assert d_dp1["has_data"] is True
        assert d_dp1["cache"] == {"hit": False, "ttl_seconds": 60}
        assert len(d_dp1["buy_curve"]) == 6
        assert len(d_dp1["sell_curve"]) == 6
        assert len(d_dp1["walls"]) >= 1

        r_dp2 = client.get("/api/v3/viz?command=depth&pair=USDT-COP&exchange=BINANCE", headers=headers)
        assert r_dp2.json()["cache"]["hit"] is True

        # 3. /flow
        r_fl = client.get("/api/v3/viz?command=flow&pair=USDT-COP&exchange=BINANCE&window=1h", headers=headers)
        assert r_fl.status_code == 200
        d_fl = r_fl.json()
        assert d_fl["has_data"] is True
        assert d_fl["summary"]["total_buy"] == 5000.0
        assert d_fl["summary"]["total_sell"] == 3200.0
        assert d_fl["summary"]["net_delta"] == 1800.0

        # 4. /arbitraje
        r_arb = client.get("/api/v3/viz?command=arbitraje&fiat=COP&capital=2000000", headers=headers)
        assert r_arb.status_code == 200
        d_arb = r_arb.json()
        assert d_arb["has_data"] is True
        assert d_arb["exchanges"]["BINANCE"]["has_data"] is True
        assert d_arb["exchanges"]["BYBIT"]["has_data"] is True
        assert len(d_arb["cross_routes"]) == 2
        assert d_arb["best_option"] is not None
    finally:
        rw.detectors_pool.shutdown(wait=True)
        clear_viz_cache()


def test_viz_arbitraje_discounts_onchain_network_fee_and_computes_break_even(monkeypatch):
    from datetime import datetime, timezone
    from core.ram_window import RamWindow
    from api.routers.commands_viz import clear_viz_cache

    monkeypatch.setenv("API_KEY", "arb-secret-key")
    monkeypatch.setenv("API_RATE_LIMIT_PER_MIN", "100")
    reset_rate_limits()
    clear_viz_cache()

    rw = RamWindow(window_seconds=3600)
    now = datetime.now(timezone.utc)
    try:
        # BINANCE sell_price = 4000.0, BYBIT buy_price = 4040.0 -> bruto +1.00%
        # Fees cross maker: Binance 0.16% + Bybit 0.00% = 0.16% -> neto antes de red = 0.84%
        binance_ads = [
            {"price": 4010.0, "quantity": 1000.0, "merchant_name": f"BB_{i}", "side": "buy", "min": 10, "max": 1000, "advNo": f"bb{i}"}
            for i in range(4)
        ] + [
            {"price": 4000.0, "quantity": 1000.0, "merchant_name": f"BS_{i}", "side": "sell", "min": 10, "max": 1000, "advNo": f"bs{i}"}
            for i in range(4)
        ]
        bybit_ads = [
            {"price": 4040.0, "quantity": 1000.0, "merchant_name": f"YB_{i}", "side": "buy", "min": 10, "max": 1000, "advNo": f"yb{i}"}
            for i in range(4)
        ] + [
            {"price": 4020.0, "quantity": 1000.0, "merchant_name": f"YS_{i}", "side": "sell", "min": 10, "max": 1000, "advNo": f"ys{i}"}
            for i in range(4)
        ]
        rw.append_snapshot("BINANCE_USDT-COP", binance_ads, timestamp=now)
        rw.append_snapshot("BYBIT_USDT-COP", bybit_ads, timestamp=now)
        monkeypatch.setattr("api.routers.commands_viz.get_global", lambda: rw)

        app = create_app()
        client = TestClient(app)
        headers = {"X-API-Key": "arb-secret-key"}

        # 1. TRC20 (1.00 USDT = 4000 COP) con capital pequeño (200,000 COP):
        # Ganancia antes de red = 200,000 * 0.84% = 1,680 COP -> tras -4,000 COP = -2,320 COP (pérdida)
        # Break-even = 4,000 / 0.0084 = 476,190.48 COP
        r_small = client.get(
            "/api/v3/viz?command=arbitraje&fiat=COP&capital=200000&network_fee_usdt=1.00",
            headers=headers,
        )
        assert r_small.status_code == 200
        d_small = r_small.json()
        route_b2y = next(r for r in d_small["cross_routes"] if r["route"] == "BINANCE -> BYBIT")
        assert route_b2y["network_fee_usdt"] == 1.0
        assert route_b2y["network_fee_fiat"] == 4000.0
        assert route_b2y["profit_fiat"] < 0
        assert route_b2y["is_above_break_even"] is False
        assert round(route_b2y["break_even_capital_fiat"], 0) == 476190

        # 2. BEP20 (0.30 USDT = 1200 COP) con capital grande (2,000,000 COP):
        # Ganancia antes de red = 16,800 COP -> tras -1,200 COP = +15,600 COP (rentable)
        r_big = client.get(
            "/api/v3/viz?command=arbitraje&fiat=COP&capital=2000000&network_fee_usdt=0.30",
            headers=headers,
        )
        assert r_big.status_code == 200
        d_big = r_big.json()
        route_big = next(r for r in d_big["cross_routes"] if r["route"] == "BINANCE -> BYBIT")
        assert route_big["network_fee_fiat"] == 1200.0
        assert route_big["profit_fiat"] == 15600.0
        assert route_big["is_above_break_even"] is True
        assert d_big["min_break_even_capital_fiat"] == route_big["break_even_capital_fiat"]

        # 3. Sin retiro (0.00 USDT): break_even == 0.0
        r_zero = client.get(
            "/api/v3/viz?command=arbitraje&fiat=COP&capital=200000&network_fee_usdt=0.00",
            headers=headers,
        )
        assert r_zero.status_code == 200
        route_zero = next(r for r in r_zero.json()["cross_routes"] if r["route"] == "BINANCE -> BYBIT")
        assert route_zero["network_fee_fiat"] == 0.0
        assert route_zero["break_even_capital_fiat"] == 0.0
        assert route_zero["profit_fiat"] == 1680.0
        assert route_zero["is_above_break_even"] is True
    finally:
        rw.detectors_pool.shutdown(wait=True)
        clear_viz_cache()
