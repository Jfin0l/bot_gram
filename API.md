# FastMoney API Reference (v4.0)

Este documento detalla los endpoints REST, WebSockets y las herramientas MCP para la comunicación con FastMoney Bot P2P.

## 🔑 Autenticación (API Key)

Todos los endpoints (excepto los públicos en `/v1/ws`) requieren el header `x-api-key: TU_CLAVE_AQUI`. De lo contrario, se devolverá un `403 Forbidden`.

---

## 🧭 Intelligence Interface (v3 Pulse)

### `GET /api/v3/pulse`
**Función:** Heartbeat consolidado de inteligencia P2P diseñado para ser consumido por IAs (LLMs/Agentes).

*   **Esquema de Respuesta (Semántica):**
    *   `description`: Resumen del propósito del endpoint.
    *   `mpi`: Objeto con `score` (0-100) y `state` (Fase de mercado).
    *   `flow`: Métricas de rotación real. incluye `velocity` (USDT/min).
    *   `context_hint`: Pistas de interpretación para el Agente (ej. "Designed for MCP").
*   **Ejemplo `curl`:**
    ```bash
    curl -H "x-api-key: your_key" "http://localhost:8000/api/v3/pulse?pair=USDT-COP"
    ```

---

## 🔬 Analytical Models & System (v3)

### `GET /api/v3/analytics/regime`
**Función:** Exposición cruda de los componentes del MPI. Ideal para científicos de datos y modelos externos.
*   **Campos Clave:** `compression_sc`, `refresh_rp`, `liquid_imbalance_li`, `depth_resilience_vs`.
*   **Lógica:** Valores normalizados (0-1) que definen el régimen competitivo.

### `GET /api/v3/system/pulse-meta`
**Función:** Telemetría de rendimiento y salud operativa.
*   **Uso:** Monitoreo humano o para agentes supervisores que verifican la integridad del scraper.

---

## 🤖 Model Context Protocol (MCP) Server

A partir de la **v4.0**, FastMoney expone herramientas directas para agentes como **Claude**, **ChatGPT** o **AutoGPT** a través del protocolo MCP.

### Herramientas Disponibles (`mcp_server.py`):
1.  `get_market_pulse(pair)`: Estado resumido de microestructura.
2.  `get_analytics_regime(pair)`: Componentes de presión crudos.
3.  `get_system_health()`: Sanidad del worker y red.

### Cómo conectar un Agente:
1. Instalar dependencias: `pip install mcp`
2. Configurar el agente para ejecutar: `python mcp_server.py`
3. El agente podrá invocar estas herramientas para tomar decisiones financieras.

---

## 📊 Market Intelligence (v1)

### `GET /api/v1/market/summary`
**Función:** Resumen rápido de microestructura para widgets de cabecera.

*   **Ejemplo `curl`:**
    ```bash
    curl -H "x-api-key: my_secure_key" "http://localhost:8000/api/v1/market/summary?pair=USDT-VES"
    ```

### `GET /api/v1/market/depth`
**Función:** Retorna el perfil de volumen agrupado por la posición en el libro (Bloques de 10). Ideal para gráficos de barras horizontales (Depth Chart).

### `GET /api/v1/merchants/top-bots`
**Función:** Lista de los 10 participantes con mayor probabilidad de automatización según el algoritmo de *Fingerprinting*.

---

## 📡 Live Streaming (WebSockets)

### `WS /api/v1/ws/market-stream?channel=market_summary`
**Función:** Actualizaciones inmediatas en cada ciclo de ingestión (<2s entre mensajes).

*   **Frecuencia:** Cada ciclo de scrap exitoso.
*   **Uso:** El Dashboard Web se suscribe a este canal para animar las agujas del MPI sin recargar la página (**High-Frequency Polling Strategy**).

---

## ⚡ Estrategia de Comunicación (v3.2+)

En la versión **v3.2**, implementamos la **High-Frequency Polling Strategy** optimizada para entornos VPS:
1.  El cliente realiza un primer `GET /pulse` para el estado inicial.
2.  Inmediatamente abre un WebSocket para recibir solo los deltas (cambios).
3.  Si el WebSocket falla (ej. por firewall del ISP), el frontend cae automáticamente a un **Polling Agresivo de 1500ms** para asegurar que el dato nunca sea viejo.
