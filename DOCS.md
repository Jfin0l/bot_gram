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
- **Rutas públicas (sin `X-API-Key`)**: `/health`, `/webhook-ttpay` y archivos estáticos del frontend (`/`, `/assets/*`, `/index.html`, `/vite.svg`).
- **Todos los endpoints `/api/*` (incluidos `/api/v3/pulse` y `/api/v3/strategy`)**: Exigen cabecera `X-API-Key` validada contra `API_KEY` / `API_KEYS` / `INTERNAL_API_KEY` (comparación en tiempo constante).
- **CORS restringido**: Configurado vía `CORS_ALLOWED_ORIGINS` (lista separada por comas; sin wildcard abierto por defecto).
- **Rate Limiting por IP**: Protección ligera en memoria por dirección IP (`API_RATE_LIMIT_PER_MIN`, default `120 req/min`, devolviendo HTTP `429` con cabecera `Retry-After`).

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

---

## 5. Inventario y Guía Completa de Comandos del Bot (v5.0)

> **Overrides multi-exchange / multi-fiat:** Todos los comandos analíticos respetan el exchange y moneda guardados en `/config`, pero aceptan overrides en línea (ej. `/spread bybit ves`, `/volume binance flow`).

### 5.1 Operativa Diaria
| Comando | Variaciones / Argumentos | Descripción |
| :--- | :--- | :--- |
| `/start` | — | Abre el **Dashboard P2P v5.0** interactivo y teclado rápido inferior (`📊 Dashboard P2P`, `⚡ Spread Rápido`, `🌊 Real Flow (1h)`, `👤 Mi Perfil`). |
| `/help` | — | Muestra el centro de ayuda v5.0 (Operativa Diaria vs. Análisis Avanzado). |
| `/TASA` | `/TASA [binance\|bybit]` | Tasas oficiales por **Mediana Profunda** y remesas referenciales. |
| `/COP`, `/VES`, `/CLP`, `/ARS` | `/[FIAT] [binance\|bybit]` | Resumen rápido de mercado por moneda fiat. |
| `/ARBITRAJE` | `/ARBITRAJE [binance\|bybit]` | Eficiencia del corredor cross-border `COP/VES`. |
| `/spread` | Sin args / `N` / `N-M` / `X%` / `X-Y%` / `>X` / `dia` / `semana` (`semanal`) / `[banco]` | Menú interactivo, spread por posición/rango, viabilidad, heatmaps 24h/7d y filtrado bancario con Survival Analysis neto. |
| `/config` (`/moneda`) | `/config` / `/config cost <valor>` | Selector de Exchange/Fiat y configuración de costo operativo (%). |

### 5.2 Análisis Avanzado
| Comando | Variaciones / Argumentos | Descripción |
| :--- | :--- | :--- |
| `/volume` | `/volume` / `/volume flow` | Liquidez expuesta, dominancia Top 5 y Real Flow Rotation (1h). |
| `/depth` | `/depth [banco]` / `/depth muro` | Simulación de slippage por ticket y muros de liquidez con fingerprinting. |
| `/volatilidad` | `/volatilidad [exchange] [fiat]` | Coeficiente de variación, estado térmico e historial 6h. |
| `/market` | `/market [exchange] [fiat]` | Market Pressure Index (MPI) y penalización por spoofing. |
| `/merchant` | `top` / `buy` / `sell` / `auto` (`bots`) / `liquid` (`grandes`) / `stable` (`estables`) / `rapidos` / `search <txt>` / `@usuario` | Rankings, modelo de probabilidad de automatización y perfiles forenses. |
| `/BUCKETS` | `/BUCKETS [par] [n]` | Últimos `n` buckets agregados de 10 minutos. |
| `/ia` | `/ia <pregunta>` | Analista P2P asistido por Google Gemini (opcional vía `AI_ENABLED`). |

### 5.3 Automatización, Cuenta, Legal y Administración
| Comando | Variaciones / Argumentos | Descripción |
| :--- | :--- | :--- |
| `/auto` | `/auto [cmd] [opc] [min]` / `/auto spread > <umbral> [min]` | Reportes periódicos (`tasa`, `spread`, `volume`, `depth`, `volatilidad`, `merchant`) y alertas condicionales por spread neto. |
| `/my_autos` | — | Lista tareas periódicas y alertas condicionales activas. |
| `/stop_auto` | `/stop_auto <ID>` / `/stop_auto_<ID>` | Elimina una automatización activa. |
| `/planes`, `/donar`, `/disclaimer` | — | Información de planes, donaciones TTPay y descargo legal. |
| `/auto_on`, `/auto_off` | `/auto_on [segundos]` | *(Admin `OWNER_ID`)* Activa/desactiva envíos globales de `/TASA` a `CHAT_ID`. |
| `/cso`, `/user`, `/announce`, `/ban`, `/unban`, `/tier`, `/exc`, `/purge_autos` | — | *(Admin `OWNER_ID`)* Consola CSO, difusión, moderación, tiers, VIP y purga de tareas. |

### 5.4 Callbacks Interactivos (`CallbackQueryHandler`)
- `^config_main$` (`cmd_config`), `^ex_` (`cb_exchange`), `^curr_` (`cb_currency`)
- `^menu_` (`cb_menu_router`: `menu_start`, `menu_spread`, `menu_spread_thresholds`, `menu_spread_help`, `menu_volume`, `menu_fiat`, `menu_depth`, `menu_merchant`, `menu_market`, `menu_help`)
- `^run_` (`cb_run_command`: `run_spread`, `run_spread_dia`, `run_spread_semana`, `run_spread_>0.5..2.0`, `run_volume`, `run_volume_flow`, `run_depth`, `run_depth_muro`, `run_merchant_auto`, `run_merchant_liquid`, `run_cop`, `run_ves`, `run_clp`, `run_ars`, `run_tasa`, `run_market`)
- `^cso_` (`cb_cso_switch`, restringido a `OWNER_ID`), `^(?:p|d)_` (`handle_callback_premium`)
