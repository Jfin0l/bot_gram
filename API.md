# FastMoney API Reference (v5.0)

Este documento detalla los endpoints REST, WebSockets y las herramientas MCP para la comunicación con FastMoney Bot P2P.

## 🔑 Autenticación (API Key)

Todos los endpoints (excepto los públicos en `/v1/ws`) requieren el header `x-api-key: TU_CLAVE_AQUI`. De lo contrario, se devolverá un `403 Forbidden`.

---

## 🧭 Intelligence Interface (v3 Pulse)

### `GET /api/v3/pulse`
**Función:** Heartbeat consolidado de inteligencia P2P diseñado para ser consumido por IAs (LLMs/Agentes).

*   **Esquema de Respuesta (Semántica):**
    *   `mpi`: Objeto con `score` (0-100) y `state` (Fase de mercado).
    *   `buy_depth` / `market_depth`: Libro de órdenes en bruto (Top 100).
    *   `flow`: Métricas de rotación real. incluye `velocity` (USDT/min).
*   **Ejemplo `curl`:**
    ```bash
    curl -H "x-api-key: your_key" "http://localhost:8000/api/v3/pulse?pair=USDT-COP"
    ```

---

## 📈 Strategic Execution Interface (v5)

### `GET /api/v3/strategy`
**Función:** Motor táctico de posicionamiento. Calcula el puesto óptimo en el mercado para alcanzar un beneficio neto configurado.

*   **Parámetros:**
    *   `target_spread` (float): Profit neto deseado (ej. `0.2`).
    *   `op_cost` (float): Costo operativo total (ej. `0.5`).
*   **Lógica de Salida:**
    *   `recommended_pos`: El primer anuncio en el libro que garantiza tu rentabilidad tras costos.
    *   `market_block`: Ventana de 10 anuncios adyacentes centrada en tu puesto objetivo para análisis de competencia.
*   **Ejemplo `curl`:**
    ```bash
    curl -H "x-api-key: your_key" "http://localhost:8000/api/v3/strategy?pair=USDT-COP&target_spread=0.5&op_cost=0.5"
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

A partir de la **v4.0**, FastMoney expone herramientas directas para agentes como **Claude**, **ChatGPT** o **AutoGPT** a través del protocolo MCP. Esto permite que la IA consulte el mercado en tiempo real sin necesidad de programar llamadas HTTP manuales.

### Especificación de Herramientas (`mcp_server.py`):

#### 📊 `get_market_pulse(pair)`
*   **Descripción:** Heartbeat resumido de la microestructura del par solicitado.
*   **Parámetros:** `pair` (string, ej: `"USDT-COP"`, `"USDT-VES"`).
*   **Información Retornada:**
    *   **MPI (Market Pressure Index):** Score numérico (0-100) y etiqueta descriptiva (CODL, NORMAL, HOT, GUERRA DE PRECIOS).
    *   **Rotación de Flujo:** Velocidad de compra efectiva detectada en USDT/min.
    *   **Delta Surplus:** Excedente neto de liquidez en el libro de órdenes.
    *   **Liquidity Walls:** Conteo de muros de liquidez detectados según el umbral institucional.

#### 🔬 `get_analytics_regime(pair)`
*   **Descripción:** Desglose forense de los 4 pilares del MPI. Ideal para análisis de competitividad profunda.
*   **Parámetros:** `pair` (string).
*   **Métricas Técnicas:**
    *   **Sc (Compresión):** Desviación del spread respecto a la media móvil.
    *   **Rp (Refresco):** Frecuencia de actualización de precios por los top 10 merchants.
    *   **Li (Desequilibrio):** Ratio de presión entre puntas de compra y venta.
    *   **Vs (Resiliencia):** Capacidad de absorción de profundidad sin slippage.

#### 🌡️ `get_system_health()`
*   **Descripción:** Monitor de integridad operativa del ecosistema FastMoney.
*   **Información Retornada:**
    *   **Status:** Estado global (`healthy` / `degraded`).
    *   **Telemetry:** Tasa de éxito de los ciclos de scrap y promedio de ejecuciones por hora.
    *   **Error Log:** Reporte del último fallo crítico detectado por el supervisor.

### Configuración del Servidor MCP:

Para integrar estas herramientas en un cliente MCP (ej: Claude Desktop), utiliza la siguiente estructura en tu archivo de configuración:

```json
{
  "mcpServers": {
    "fastmoney-analyzer": {
      "command": "/ruta/al/.venv/bin/python3",
      "args": ["/ruta/al/proyecto/mcp_server.py"],
      "env": {
        "API_KEY": "TU_CLAVE_API",
        "BASE_URL": "http://TU_IP_SERVIDOR:8000"
      }
    }
  }
}
```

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
