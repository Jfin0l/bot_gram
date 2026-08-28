# Análisis Completo del Repositorio `bot_gram` (FastMoney Bot P2P v5.0)

Este documento es una memoria detallada sobre la arquitectura, funcionamiento y estructura del proyecto **FastMoney Bot P2P**, una terminal analítica avanzada para mercados P2P (Peer-to-Peer).

## 1. Visión General del Proyecto

**FastMoney Bot P2P** es una herramienta diseñada para analizar en tiempo real el mercado P2P de criptomonedas (principalmente **Binance P2P** y **Bybit P2P**). Su objetivo principal es aplicar conceptos de microestructura de mercado para brindar a los comerciantes (merchants) información estadística y estratégica que les permita posicionar sus anuncios (ads) de la forma más rentable posible, identificando guerras de precios, liquidez real, muros (walls) e incluso la presencia de bots.

Destaca por estar altamente optimizado para ejecutarse en entornos con recursos muy limitados (ej. VPS con menos de 1GB de RAM), estabilizando el consumo en unos ~300MB a través de técnicas extremas de gestión de memoria.

## 2. Arquitectura "Hybrid Core" (Multiprocesamiento)

El sistema no es un solo script, sino un ecosistema de tres procesos independientes que se orquestan (usualmente mediante `PM2`):

1. **The Ingestion Worker (`scripts/run_worker.py`)**:
   - **Misión**: Se encarga del *scraping* de los datos P2P. Consulta las APIs/REST de los exchanges a intervalos controlados (ej. cada 60s) para extraer hasta 100 anuncios por lado (compra y venta).
   - **Procesamiento**: Inyecta los datos directamente en la memoria volátil (**RAM Window**).
   - Es el componente que hace el trabajo pesado de I/O de red.

2. **The API Gateway & Strategy Engine (`api/main.py`)**:
   - **Misión**: Servidor web basado en **FastAPI**.
   - **Procesamiento**: Calcula lógicas complejas de posicionamiento estratégico (rutas `/api/v3/strategy`) y maneja conexiones persistentes por **WebSockets** para enviar datos en tiempo real (< 10ms) hacia un Dashboard Frontend.

3. **The Telegram Bot (`services/telegram_bot_main.py` y `scripts/run_bot.py`)**:
   - **Misión**: La interfaz principal de cara al usuario.
   - **Procesamiento**: Interpreta comandos de Telegram (`/market`, `/spread`, etc.), consulta la base de datos SQLite para datos históricos y la RAM Window para datos en vivo, respondiendo con análisis detallados al chat.

## 3. Optimizaciones Críticas (Cómo sobrevive con 1GB de RAM)

El núcleo del rendimiento (`core/`) incluye soluciones muy técnicas para evitar la sobrecarga:

- **RAM Window (`core/ram_window.py`)**: En vez de almacenar listas infinitas o insertar cada tick en base de datos, usa búferes circulares veloces (`collections.deque`) para retener estrictamente las últimas 3 horas operativas.
- **DataClasses eficientes**: Se usa `@dataclass(slots=True)` para los objetos de anuncios (Ads) y Snapshots. Esto deshabilita la creación del diccionario interno dinámico `__dict__` que usa Python por defecto, ahorrando decenas de megabytes en memoria para miles de objetos.
- **SQLite Seguro (`core/db.py`)**: Uso de *Thread Pools* específicos, un pool por hilo (`threading.local()`), `WAL` journaling agresivo y `isolation_level=None` para evitar *Deadlocks* (el clásico error `database is locked`) durante consultas concurrentes.
- **Escrituras diferidas**: Mientras en RAM todo fluye cada 60s, en la base de datos (SQLite) solo se consolida una instantánea a largo plazo cada **10 minutos**, protegiendo el disco de saturación I/O.
- **Pares Compuestos (Compound Pairs)**: Uso de nomenclaturas como `BYBIT_USDT-COP` para separar lógicamente los datos de exchanges distintos sin que colisionen en la memoria.

## 4. Fundamentos Metodológicos (El "Cerebro")

El bot abstrae el símbolo (no importa si es COP, VES o MXN) y aplica modelos matemáticos estándar:

### 4.1 Market Pressure Index (MPI)
Es el termómetro principal (escala 0-100) que mide la agresividad y competencia del mercado basado en 4 pilares:
1. **Compresión de Spread (35%)**: Qué tan pequeño está el diferencial frente a su promedio histórico.
2. **Intensidad de Refresco (25%)**: Velocidad a la que cambian los precios (Top 10 merchants).
3. **Desequilibrio de Liquidez (20%)**: Diferencia de volumen ofertado entre compra y venta.
4. **Resiliencia de Profundidad (20%)**: El *slippage* (deslizamiento de precio) real que sufriría una orden de 10,000 USD.
*(Además, penaliza mercados si detecta muros falsos o "Spoofing" - Ghost Liquidity).*

### 4.2 Estado Térmico (Thermal State)
Categoriza rápidamente el mercado:
- ❄️ **COLD**: Estable, profundo, poca volatilidad.
- ⚖️ **NORMAL**: Equilibrio estándar.
- 🔥 **HOT**: Alta volatilidad y guerras de precios agresivas.

### 4.3 Posicionamiento Estratégico (POS)
Simula ganancias netas. Resta costos operativos al *Spread Bruto* e itera sobre los anuncios en el libro de órdenes (Order Book) hasta sugerir la primera posición donde se cumpla el objetivo de rentabilidad del comerciante.

### 4.4 Inteligencia y Detección (Fingerprinting)
- **Muros de Liquidez**: Detecta anuncios con más de 25k USDT o 3 veces el promedio.
- **Bots & Market Makers**: Clasifica a los usuarios por su latencia de respuesta (cambios en milisegundos tras variar la punta).

## 5. Estructura de Directorios

- `core/`: Motor central (gestión de RAM, base de datos, configuraciones globales, pipelines de cálculo).
- `scripts/`: Puntos de entrada para trabajadores de fondo (ej. `run_worker.py`).
- `api/`: Servidor FastAPI, manejo de sockets y rutas REST.
- `services/`: Lógica del Bot de Telegram (comandos en `services/telegram/handlers`, reportes IA, etc.).
- `adapters/` & `exchanges/`: Conectores o factorías de integración (Binance/Bybit).
- `frontend/`: Potencial dashboard o cliente web en desarrollo.
- `knowledge/`: Posible repositorio de contexto.

## 6. Resumen de Comandos Principales del Bot
- `/config` / `/moneda`: Configurar mercado objetivo (ej. Bybit USDT-COP).
- `/market`: Resumen rápido de salud (MPI, estado térmico).
- `/spread`, `/arbitraje`: Análisis de rentabilidad de las puntas y oportunidades entre ellas.
- `/volume`, `/depth`: Análisis de tamaño, liquidez y detección de "muros".
- `/merchant`: Forense de competidores y detección de bots.
- `/auto`: Automatización de reportes (modo alerta recurrente).
- `/ia`: (Premium) Consultas procesadas con un asistente (GPT) sobre datos reales.
- Comandos de Admin: `/cso` (Dashboard), `/ban`, `/announce`.

---
**Conclusión para Trabajo Futuro:**
La aplicación es sumamente sólida en la capa de datos. Para trabajar en ella será importante tener en mente que:
1. No se deben romper las abstracciones de `@dataclass(slots=True)`.
2. Las consultas intensas o bloqueantes deben usar las conexiones SQLite seguras ya provistas.
3. El agregar un nuevo par o moneda es tan fácil como editar diccionarios en `app_config.py` y correr todo nuevamente, ya que la lógica es agnóstica de mercado.
