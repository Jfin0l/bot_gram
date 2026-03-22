# FastMoney API Reference (v3.5)

Este documento detalla los endpoints REST y WebSockets para la comunicación con FastMoney Bot P2P.

## 🔑 Autenticación (API Key)

Todos los endpoints requieren el header `x-api-key: TU_CLAVE_AQUI`. De lo contrario, se devolverá un `403 Forbidden`.

---

## 🧭 Real-time Heartbeat (Pulse API)

### `GET /api/v3/pulse`
**Función:** Endpoint consolidado de inteligencia de mercado en tiempo real (<100ms).

*   **Query Params:**
    *   `pair`: El par de mercado (default: `USDT-COP`).
    *   `history`: (Booleano) Si se desea incluir el mapa de calor de spread de 24h.
*   **Ejemplo `curl`:**
    ```bash
    curl -H "x-api-key: my_secure_key" "http://localhost:8000/api/v3/pulse?pair=USDT-COP&history=true"
    ```
*   **Response (Minified):**
    ```json
    {
      "status": "pulse_ok",
      "mpi": { "score": 85, "state": "GUERRA DE PRECIOS" },
      "flow": { "rotated_buy": 12500.5, "delta_surplus": 5000.0, "velocity": {"buy": 208, "sell": 125} },
      "walls": [ { "side": "sell", "price": 3950, "volume": 120000 } ]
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
