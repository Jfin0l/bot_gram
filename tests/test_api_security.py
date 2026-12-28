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
