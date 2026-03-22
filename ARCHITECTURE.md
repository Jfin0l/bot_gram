# FastMoney Bot P2P — Arquitectura Técnica (v3.5)

Este documento describe la infraestructura, el modelo de datos y las optimizaciones de recursos diseñadas para mantener la Terminal de Inteligencia FastMoney operando bajo restricciones estrictas de hardware (VPS < 1GB RAM).

## 1. Modelo de Multiprocesamiento (The Hybrid Core)

FastMoney no es un programa único, sino un ecosistema de tres procesos paralelos orquestados por **PM2**:

1.  **The Ingestion Worker (`run_worker.py`):**
    *   **Función:** Scrapear datos P2P, inyectarlos en la **RAM Window** y ejecutar los algoritmos de detección (MPI, Walls, Rotation).
    *   **Naturaleza:** CPU/Network intensivo. Es el único que escribe en la memoria volátil de corto plazo.
2.  **The Telegram Bot (`run_bot.py`):**
    *   **Función:** Interfaz de usuario vía Telegram. Consulta la base de datos (SQLite) para análisis históricos y la RAM para análisis en tiempo real.
    *   **Naturaleza:** Event-driven (I/O intensivo).
3.  **The API Gateway (`api/main.py`):**
    *   **Función:** Servidor FastAPI que expone los datos de la RAM Window al Dashboard Web. Maneja WebSockets para streaming en vivo.
    *   **Naturaleza:** Concurrencia masiva.

## 2. El Puente Sincrónico (Data Bridge)

Debido a que el Worker y la API viven en el mismo entorno de sistema pero operan de forma independiente, implementamos un **Bridge de Sincronización**:

*   **Ingestión:** Cuando el scraper finaliza un ciclo, actualiza el objeto `RAMWindow`.
*   **Callback:** El `RAMWindow` dispara un `on_update_callback`.
*   **Broadcast:** La API captura este evento y realiza un broadcast vía **WebSockets** a todos los clientes conectados, asegurando que el Dashboard reciba el dato en < 10ms tras su procesamiento.

## 3. Gestión de Recursos Extrema (1GB RAM Optimization)

El mayor desafío técnico es mantener el análisis de miles de anuncios en solo **1GB de RAM**. Las técnicas utilizadas son:

*   **RAM Window (Deques):** En lugar de listas infinitas, se usan `collections.deque` con longitudes fijas (ej. 60 minutos). Los datos viejos se purgan automáticamente, liberando memoria instantáneamente.
*   **Minified JSON API:** Los payloads de la API están comprimidos y minificados. No se envían nombres descriptivos largos en el JSON si un código de 2 letras basta.
*   **SQLite for Long-term:** Los logs de uso y los históricos de 7 días no viven en RAM, sino en SQLite con índices agresivos para consultas de < 50ms.
*   **Lazy Loading:** Los módulos de análisis complejos (NumPy, Scikit-learn) solo se cargan si el comando es disparado por un usuario.

## 4. Diagrama de Flujo de Datos

```mermaid
graph TD
    P2P[P2P Scrapers] -->|Ad Snapshots| RW[RAM Window]
    RW -->|MPI Calculation| AN[Analytics Engine]
    AN -->|Real-time Pulse| WS[WebSocket Stream]
    WS -->|Live Updates| DB[Web Dashboard]
    RW -->|Periodic Save| SQL[SQLite DB]
    TG[Telegram Bot] -->|Query| RW
    TG -->|History Query| SQL
```
