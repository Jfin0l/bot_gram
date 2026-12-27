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
