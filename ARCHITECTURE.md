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

El gran hito técnico resuelto ha sido optimizar el análisis de miles de anuncios en vivo consumiendo una fracción mínima de hardware. Actualmente, el ecosistema completo (Worker, API y Telegram Bot) mantiene un **consumo consolidado y totalmente estable de \~300MB de RAM**, haciéndolo extremadamente fluido en VPS de 1GB. Las técnicas clave utilizadas son:

*   **RAM Window (Deques & Slots):** En lugar de listas infinitas, se usan `collections.deque` con longitudes fijas de `RAM_WINDOW_HOURS=3` horas. Las clases de datos (`Ad`, `Snapshot`) implementan nativamente `@dataclass(slots=True)` para eliminar el overhead de memoria (diccionarios dinámicos ocultos), ahorrando decenas de megabytes.
*   **Multi-Exchange Support:** Implementación de adaptadores optimizados para **Binance P2P** y **Bybit P2P** sin dependencias pesadas (utilizando `requests` nativo), manteniendo la huella de memoria del Worker por debajo de 60MB.
*   **Thread Pools Seguros:** La inyección de eventos en RAM utiliza un `ThreadPoolExecutor` limitado, previniendo la concurrencia masiva (Thread Explosions) al procesar miles de compras y ventas.
*   **SQLite Connection Pools & Autocommit Nativo:** El acceso a disco histórico utiliza un pool por hilo (`threading.local()`), journaling `WAL` agresivo, y setea explícitamente `isolation_level=None`. Esto previene que el driver de Python abra "transacciones pasivas" durante las sentencias `SELECT`, evitando que los hilos concurrentes choquen y rompiendo por completo los *Deadlocks* (el temido `database is locked`).
*   **Data Cleanup & Minified API:** Los payloads de la API están comprimidos. Adicionalmente, se purgó el almacenamiento innecesario de JSON en crudo directo a Base de Datos (`raw_responses`), alivianando el disco y acelerando su escritura en más del 80%.
*   **Lazy Loading:** Los módulos de análisis complejos solo se cargan si el comando es disparado por un usuario o por tareas programadas a intervalos conservadores.
*   **Agnostic Data Pipeline:** El motor de captura y procesamiento (`pipeline.py`) desacopla la lógica analítica de los símbolos de moneda. Esto permite escalar a cualquier mercado P2P global modificando únicamente diccionarios de configuración en `app_config.py`.

## 4. Metodología de Escalado (Agnostic Scaling)

Para integrar un nuevo mercado (ej. MXN, TRY, NGN):

1.  **Capa Ingestión:** Añadir el par a `CONFIG['pares']` en `core/app_config.py`. El Worker comenzará a scrapear y llenar la `RAMWindow` bajo ese nombre de par.
2.  **Capa Pipeline:** Al estar diseñado de forma genérica, `pipeline.py`
    - 🧱 **Depth Analyzer**: Mapeo de muros de liquidez y detección de Spoofing (>25k USDT).
    - 🧭 **Microstructure Engine**: MPI Evolution con detección de Liquidez Fantasma.
    - 🚢 **Survival Analysis**: Cálculo de rentabilidad neta basada en costos configurables.
    - 🤖 **Agent Ready (MCP)**: Servidor nativo para conexión con agentes autónomos.
3.  **Capa Bot:** Los comandos genéricos como `/spread [MONEDA]` resuelven el código dinámicamente. El usuario puede forzar cualquier par con `/spread MXN` incluso sin botones en el teclado interactivo.
4.  **Capa Notificador:** El sistema de alertas detecta el código ISO y visualiza la bandera correspondiente si se define en el mapeo de `notifier.py`.

## 4. Diagrama de Flujo de Datos

```mermaid
graph TD
    P2P[P2P Scrapers] -->|Ad Snapshots| RW[RAM Window]
    RW -->|MPI Calculation| AN[Analytics Engine]
    AN -->|Real-time Pulse| WS[WebSocket Stream]
    WS -->|Live Updates| DB[Web Dashboard]
    RW -->|Periodic Save| SQL[SQLite DB Connection Pool]
    TG_HAND[services/telegram/handlers] -->|Query| RW
    TG_MAIN[telegram_bot_main.py] --> TG_HAND
    TG_HAND -->|History Query| SQL
```
