# Changelog — FastMoney Bot P2P (`bot_gram`)

Todos los cambios relevantes del proyecto se documentan en este archivo.

## [v5.0.0] — 2026-12-27

### Estabilidad, Pruebas y Calidad de Datos
- **Suite de pruebas aislada (`pytest`)**: configuración en `pytest.ini` y `tests/conftest.py` con base de datos temporal por test (30 pruebas unitarias cubriendo detectores, comandos core, exchanges, seguridad API, telemetría y visualización).
- **Filtrado de anuncios en Binance y Bybit**: descarte automático de anuncios no comerciables, exclusivos/promocionales, micro-montos (< 10 USDT) y precios *outlier* (±10% respecto a la mediana), más traducción de IDs bancarios en Bybit (`BYBIT_PAYMENT_MAP`) para Colombia, Venezuela, Perú (`BCP`, `Interbank`, `Yape`, `Plin`) y México (`SPEI`, `BBVA México`, `STP`).
- **Expansión modular de mercados**: habilitados `USDT-PEN`, `USDT-MXN` y `USDC-COP` en `core/app_config.py` y soporte de extracción de `asset` en `scripts/run_worker.py`.
- **Calibración del MPI (`Vs`)**: resuelto `ImportError` en el pilar de resiliencia de profundidad y reutilización unificada de `depth.calculate_slippage`.
- **Retención automática de SQLite**: política de poda diaria `prune_old_records(days=7)` con `PRAGMA wal_checkpoint(TRUNCATE)` sobre tablas históricas volátiles incluida `bot_usage_logs`, preservando usuarios, configuraciones y agregados.

### Seguridad API, Tokens Personales y Telemetría
- **Autenticación `X-API-Key` y protección de red**: protección de todos los endpoints `/api/*`, política CORS configurable vía `CORS_ALLOWED_ORIGINS` y rate limiting ligero en memoria por IP (`API_RATE_LIMIT_PER_MIN`).
- **Tokens personales (`web_token`) y comando `/web`**: columna única e indexada en `user_preferences` vinculada al `telegram_id`, generación/rotación desde Telegram (`/web`, `/web rotar`), enlace de acceso HTTPS en 1 clic (`WEB_PUBLIC_URL/?token=...`) y auto-login en frontend con limpieza automática de URL (`window.history.replaceState`).
- **Telemetría optimizada**: throttle en memoria de 5 minutos por `(user_id, endpoint)` para registros `WEB:*` en `bot_usage_logs` y comando admin `/user` ampliado con desglose de actividad Telegram + Web.

### Dashboard Web v5.0 y Consola Visual Interactiva
- **Arquitectura en 2 pestañas (`frontend/src/App.jsx`)**:
  - **Pestaña 1 — Calculadora y Posición**: presets de costos operativos (Binance Maker, 4x1000, Bybit Maker), tooltips accesibles, guía rápida (`QuickHelpGuide.jsx`) y **Semáforo Dinámico** combinando horario UTC-5 con el spread neto real del momento.
  - **Pestaña 2 — Consola Visual de Comandos (`CommandLab.jsx`)**: terminal interactiva conectada al endpoint unificado `GET /api/v3/viz` con caché TTL en RAM (`60s` tiempo real / `300s` históricos) y gráficos puros SVG/Tailwind para `/spread` (Mapa de Calor 7×24h), `/depth` (Depth Chart escalonado con muros), `/flow` (Barras Divergentes) y `/arbitraje` (Binance vs. Bybit con fees on-chain configurables y cálculo de capital mínimo Break-Even).
