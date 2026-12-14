# FastMoney Bot P2P (`bot_gram`) — Documentación Técnica v5.0

Documentación unificada de arquitectura, metodología de microestructura, API/MCP y operación en VPS para **FastMoney Bot P2P** (Binance P2P y Bybit P2P).

---

## 1. Arquitectura del Sistema (v5.0)

FastMoney está diseñado para operar de forma continua en un **VPS con menos de 1 GB de RAM**, manteniendo un consumo consolidado cercano a **~300 MB**.

### 1.1 Procesos y Orquestación (`pm2.config.js`)
Actualmente `pm2.config.js` orquesta dos procesos principales bajo `./.venv/bin/python3`:
1. **`bot_gram` (`scripts/run_bot.py` → `services/telegram_bot_main.py`)**: Interfaz de Telegram (`/TASA`, `/spread`, `/volume`, `/depth`, `/market`, `/merchant`, `/auto`, `/auto_on`, `/ia`, consola CSO), scheduler de tareas y acceso a RAM/SQLite.
2. **`api_gram` (`api/main.py`)**: Servidor **FastAPI / Uvicorn** (`0.0.0.0:8000` por defecto). Expone la API REST/WebSocket y sirve los archivos estáticos del dashboard React desde `frontend/dist/`.
3. **Worker de ingestión independiente (`scripts/run_worker.py`)**: Disponible en el repositorio para despliegues con ingestión separada que empuja datos hacia `/api/v3/pulse/internal` *(no declarado aún en `pm2.config.js`)*.

```mermaid
graph TD
    subgraph Exchanges
        B[Binance P2P]
        BY[Bybit P2P]
    end

    FACT[exchanges/factory.py] --> B
    FACT --> BY
    FACT --> RW[core/ram_window.py<br/>RAM Window 3h · slots=True]

    RW -->|Snapshots & Detección| AN[services/analytics/*]
    RW -->|Consolidación periódica| SQL[(SQLite WAL Pool<br/>core/db.py)]
    RW -->|Callbacks| API[api/main.py<br/>FastAPI :8000]

    API -->|REST / WS| FE[Dashboard React<br/>frontend/dist/]
    API -->|HTTP| MCP[mcp_server.py]

    TG[services/telegram/handlers/commands.py] --> RW
    TG --> SQL
    TG -.->|Opcional: GEMINI_API_KEY| AI[services/ai/gemini_client.py<br/>Google Gemini]
```

### 1.2 Optimizaciones para VPS < 1 GB RAM
- **RAM Window (`core/ram_window.py`)**: Búferes circulares (`collections.deque`) limitados a `RAM_WINDOW_HOURS=3` con profundidad de hasta 100 anuncios por lado. Los modelos `Ad` y `Snapshot` usan `@dataclass(slots=True)` para eliminar `__dict__` por instancia.
- **SQLite sin bloqueos (`core/db.py`)**: Pool por hilo (`threading.local()`), `PRAGMA journal_mode=WAL`, `PRAGMA synchronous=NORMAL`, `isolation_level=None` (autocommit nativo) y creación automática del directorio padre de `DB_PATH`.
- **Escrituras diferidas**: La memoria volátil se refresca cada ~60 s sin activar rate-limits de exchanges, mientras los snapshots históricos se consolidan a disco cada 10 minutos.
- **Pares Compuestos (`EXCHANGE_ASSET-FIAT`)**: Formato `BINANCE_USDT-COP`, `BYBIT_USDT-VES`, etc., aislando métricas por exchange sin colisiones.

### 1.3 Módulo de IA Opcional (Google Gemini)
- El proveedor de IA del comando `/ia` es **Google Gemini** (`services/ai/gemini_client.py`, vía REST con `httpx`).
- El módulo es **estrictamente opcional**: se controla mediante `GEMINI_API_KEY` y `AI_ENABLED` (`true` por defecto).
- Si `GEMINI_API_KEY` está ausente/vacía o `AI_ENABLED=false`, el bot arranca sin errores ni warnings críticos y `/ia` responde de forma segura indicando que el módulo está en mantenimiento, sin afectar los comandos de mercado en tiempo real.

### 1.4 Estructura de Directorios
- `core/`: Configuración (`app_config.py`), ventana RAM (`ram_window.py`), pools SQLite (`db.py`, `user_db.py`), pipeline de tasas (`pipeline.py`), formateo (`notifier.py`), scheduler y detectores (`core/detectors/`).
- `exchanges/`: Adaptadores nativos para Binance y Bybit (`factory.py`, `binance.py`, `bybit.py`).
- `api/`: FastAPI (`main.py`), seguridad (`middleware.py`), WebSockets (`websocket_manager.py`) y routers (`pulse`, `strategy`, `market_intel`, `analytics`, `payments`, `system`).
- `services/`: Handlers de Telegram (`services/telegram/handlers/commands.py`), analítica (`services/analytics/`), usuarios/automatizaciones (`services/users/`), pagos (`services/payments/`) e IA Gemini (`services/ai/`).
- `frontend/`: Dashboard React 18 + Vite + Tailwind CSS + Framer Motion (build en `frontend/dist/`).
- `scripts/`: Arranque de bot/worker y mantenimiento de BD.
- `tests/`: Suite `pytest` aislada con base de datos temporal vía `tests/conftest.py`.

---

## 2. Metodología de Microestructura P2P (v5.0)

El motor analítico es **agnóstico a la moneda**: cualquier par configurado en `core/app_config.py` se procesa con los mismos modelos matemáticos.

### 2.1 Mediana Profunda (`/TASA`)
Para mitigar anomalías y ruido en las primeras posiciones del libro, `core/pipeline.py` calcula las tasas de referencia tomando la **mediana estadística** sobre la ventana profunda de posiciones **40 a 60** (con fallback a posiciones **10 a 30** si el libro es menor).

### 2.2 Market Pressure Index (MPI, escala 0–100)
Termómetro de agresividad competitiva sobre los últimos 60 minutos basado en 4 pilares + penalización anti-spoofing:
1. **Compresión de Spread (`Sc`, 35%)**: Proximidad del spread actual frente a su promedio histórico.
2. **Intensidad de Refresco (`Rp`, 25%)**: Velocidad de actualización de precios del Top 10 de merchants.
3. **Desequilibrio de Liquidez (`Li`, 20%)**: Ratio de volumen Buy/Sell en los primeros bloques del libro.
4. **Resiliencia de Profundidad (`Vs`, 20%)**: Slippage real para ejecutar una orden de 10,000 USD.
5. **Ghost Liquidity Penalty**: Penalización de **15 puntos** al detectar *spoofing* (muros > 25,000 USDT cancelados sin consumo real).

**Estado Térmico (Thermal State):**
- `COLD`: Mercado profundo, líquido y estable.
- `NORMAL`: Equilibrio competitivo estándar.
- `HOT`: Alta volatilidad, spreads comprimidos y guerras de precios.

### 2.3 Real Flow Rotation y Superávit Delta
A diferencia del volumen estático listado, mide el **volumen realmente rotado** comparando snapshots consecutivos (`Snapshot_T` vs `Snapshot_T-1`) por `ad_id`/`advNo`:
- **Presión de Compra / Venta**: Volumen rotado en cada lado del libro.
- **Superávit Delta (Rotación Neta)**: Diferencia entre volumen rotado de compra y de venta (`buy_pressure - sell_pressure`). Valores positivos indican predominio de presión compradora; valores negativos, predominio de presión vendedora.
- **Segmentación por ticket**: `RETAIL` (< 500 USDT) vs `INSTITUTIONAL` (> 5,000 USDT).

### 2.4 Posicionamiento Estratégico (`/api/v3/strategy` y `/spread`)
1. **Spread Bruto**: `Gross_Spread = ((Sell_Price - Buy_Price) / Buy_Price) * 100`
2. **Beneficio Neto**: `Net_Profit = Gross_Spread - Op_Cost%`
3. **Posición Recomendada (POS)**: Recorre linealmente los primeros anuncios del libro hasta encontrar la primera posición donde `Net_Profit >= Target_Spread`, devolviendo la ventana adyacente (`market_block`).

### 2.5 Detección de Muros y Fingerprinting de Participantes
- **Muro de Liquidez**: Anuncio con volumen > 25,000 USDT o > 3x el promedio del Top 10.
- **Clasificación de Merchants**: Puntaje de automatización (0–100%) ponderando frecuencia de cambios de precio, persistencia en Top 3 y velocidad de relist, junto con una firma conductual determinista (*Behavioral Fingerprint*).

---

## 3. Referencia de API y Servidor MCP

### 3.1 Seguridad y Middleware (`api/middleware.py`)
- **Rutas públicas (sin `x-api-key`)**: Archivos estáticos (`/`, `/assets/*`, `/index.html`, `/vite.svg`) y los endpoints del dashboard `/api/v3/pulse`, `/api/v3/strategy` y `/api/v1/ws/market-stream`.
- **Resto de `/api/*`**: Requieren header `x-api-key` (validado contra `INTERNAL_API_KEY` en el entorno) con rate limiting para claves externas (30 req/min).

### 3.2 Endpoints Principales
| Método | Ruta | Descripción |
| :--- | :--- | :--- |
| `GET` | `/api/v3/pulse?pair=USDT-COP&exchange=BINANCE` | Heartbeat consolidado: `mpi`, `flow`, `walls`, `merchants`, `buy_depth`, `market_depth`. |
| `GET` | `/api/v3/strategy?pair=USDT-COP&exchange=BINANCE&target_spread=1.0&op_cost=0.5` | Posición recomendada (`recommended_pos`), `calculation` y ventana `market_block`. |
| `GET` | `/api/v3/analytics/regime` | Pilares crudos del MPI (`compression_sc`, `refresh_rp`, `liquid_imbalance_li`, `depth_resilience_vs`). |
| `GET` | `/api/v3/system/pulse-meta` | Telemetría operativa del scraper y ventana RAM. |
| `GET` | `/api/v1/market/summary` | Resumen rápido de microestructura para cabeceras. |
| `GET` | `/api/v1/market/depth` | Perfil de volumen agrupado por bloques de profundidad. |
| `GET` | `/api/v1/merchants/top-bots` | Top 10 participantes por probabilidad de automatización. |
| `WS` | `/api/v1/ws/market-stream` | Canal WebSocket para actualizaciones en vivo. |
| `GET` | `/debug-ping` | Diagnóstico rápido de disponibilidad del servidor. |

> **Nota sobre el Frontend actual:** El hook `frontend/src/hooks/useMarketStream.js` opera con polling HTTP cada 1.5 s hacia `/api/v3/pulse` y `/api/v3/strategy`.

### 3.3 Servidor MCP (`mcp_server.py`)
Expone herramientas para agentes autónomos:
- `get_market_pulse(pair)`: MPI, flujo rotado, Superávit Delta y muros.
- `get_analytics_regime(pair)`: Desglose de los 4 pilares del MPI (`Sc`, `Rp`, `Li`, `Vs`).
- `get_system_health()`: Estado (`healthy`/`degraded`), telemetría y último error.

---

## 4. Despliegue en VPS y Escalado Agnóstico

### 4.1 Despliegue con `deploy.sh`
- Crea/activa `.venv`, instala `requirements.txt`, ejecuta `scripts/maintain_db.py`, compila el frontend (`cd frontend && npm install && npm run build`, generando `frontend/dist/`) e inicia los procesos de `pm2.config.js`.
- `api/main.py` escucha por defecto en `0.0.0.0:8000` (`API_HOST` / `API_PORT` en `.env`).
- `deploy.sh` **no** configura Nginx ni firewall (`ufw`); cualquier proxy inverso o regla de puerto debe configurarse aparte en el servidor.

### 4.2 Escalado a Nuevas Monedas
1. Añadir el par y moneda en `core/app_config.py`.
2. (Opcional) Añadir la bandera ISO en `core/notifier.py`.
3. Verificar con `pytest -q` antes de desplegar.
