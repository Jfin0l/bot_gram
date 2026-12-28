# FastMoney Bot P2P — Terminal de Inteligencia P2P v5.0

Terminal analítica de alta precisión para el mercado P2P. Diseñada bajo principios académicos de microestructura de mercado, proporcionando a traders herramientas para la toma de decisiones basada en datos estadísticos.

- 🏗️ **Multi-Exchange Adapter**: Soporte nativo para **Binance P2P** y **Bybit P2P** (`ExchangeFactory`) con filtrado de anuncios inelegibles/outliers y mapeo bancario (`COP`, `VES`, `PEN`, `MXN` y `USDC-COP`).
- 🧠 **RAM Window Optimization**: Gestión eficiente de memoria usando `@dataclass(slots=True)` y retención ajustada a 3 horas (< 300 MB en VPS).
- 🎯 **Dashboard Web v5.0 en 2 Pestañas**:
  1. **Calculadora y Posición**: simulación de posición (`#`), presets de costos operativos, tooltips interactivos y **Semáforo Dinámico** (franja UTC-5 + spread neto real).
  2. **Consola Visual de Comandos (`/comandos`)**: terminal interactiva conectada a `/api/v3/viz` con caché TTL en RAM (`60s` tiempo real / `300s` históricos) y gráficos puros SVG/Tailwind (`/spread` Heatmap, `/depth` Depth Chart + muros, `/flow` Barras Divergentes y `/arbitraje` Binance vs. Bybit con fees on-chain y Break-Even).
- 🔐 **Seguridad API y Acceso Personal (`/web`)**: Autenticación `X-API-Key` con clave maestra (`.env`) y `web_token` personal por usuario de Telegram, auto-login en 1 clic (`?token=...` + limpieza de URL), throttle de telemetría web cada 5 min y rate limiting por IP.
- 🔗 **Compound Pairs Architecture**: Sistema de nombres `EXCHANGE_ASSET-FIAT` (ej. `BYBIT_USDT-COP`, `BINANCE_USDT-PEN`, `BINANCE_USDC-COP`) sin colisión de datos.
- 🧵 **SQLite WAL Pool & Poda Diaria Automática**: Pool por hilo sin bloqueos (`database is locked`) y retención automática (`prune_old_records`, `days=7`) incluyendo `bot_usage_logs` y `PRAGMA wal_checkpoint(TRUNCATE)`.

## 🎓 Fundamentos Metodológicos (Manual del Estudiante)

### 🧭 Market Pressure Index (MPI)
El MPI mide la agresividad competitiva en una escala de 0 a 100 mediante la siguiente ponderación:
- **35% Compresión de Spread (Sc):** Diferencia entre el spread actual y el promedio histórico.
- **25% Intensidad de Refresco (Rp):** Frecuencia de cambios de precio en 300 segundos.
- **20% Desequiliblio de Liquidez (Li):** Ratio de volumen entre las puntas de compra y venta.
- **20% Resiliencia de Profundidad (Vs):** Capacidad del mercado para absorber órdenes masivas.

### 🧱 Definición de Muro de Liquidez (Liquidity Wall)
Se considera un "Muro" a cualquier orden que cumpla con:
- **Fórmula de Umbral:** $Volumen_{ad} > 3 \times \overline{Volumen}_{top10}$ o un volumen absoluto $> 25,000$ USDT.

### 🌡️ Estado Térmico (Thermal State)
Estandarización de la temperatura del mercado para interpretación rápida:
- **❄️ COLD:** Mercados líquidos, estables, profundos y con baja volatilidad.
- **⚖️ NORMAL:** Condiciones estándar de mercado con equilibrio dinámico.
- **🔥 HOT:** Alta volatilidad, spreads comprimidos y competencia agresiva.

## ✨ Comandos Académicos Destacados
- `/market`: Análisis integral de microestructura y driver principal de precio.
- `/volatilidad`: Cálculo de desviación típica con motor NumPy.
- `/depth muro`: Localización técnica de muros con Merchant Fingerprinting.

## 🤖 Comandos Disponibles

### 🛠️ Configuración, Acceso Web y Mercado
- `/web` (`/web rotar`) — Genera tu `web_token` personal y enlace directo de 1 clic (`WEB_PUBLIC_URL/?token=...`) para el Dashboard Web.
- `/config` — Menú interactivo de Selección de Mercado (Binance/Bybit), Moneda Base y costo operativo (`/config cost <valor>`).
- `/moneda` — Acceso directo a la configuración de moneda fiat.
- `/tasa` — Tasas oficiales basadas en **Mediana Profunda**. Soporta override: `/tasa bybit`.
- `/ves` / `/cop` / `/ars` / `/clp` — Resumen rápido del par fiat configurado (mercados soportados en `CONFIG`: `COP`, `VES`, `CLP`, `ARS`, `PEN`, `MXN` y `USDC-COP`).
- `/disclaimer` — Marco legal y de responsabilidad de la herramienta.

### 📉 Análisis de Spread y Arbitraje
- `/spread` — Menú interactivo de spreads (Top 5, Heatmap 24h/7d, Semanal).
- `/spread bybit 10` — Consulta ad-hoc para un exchange específico.
- `/spread <banco>` — Spread filtrado por método de pago (ej: `/spread bancolombia`).
- `/spread >X.X` — Análisis de viabilidad técnica para rentabilidad neta.
- `/arbitraje` — Análisis cruzado de oportunidades entre puntas (y comparativa Binance vs. Bybit con fees on-chain y Break-Even en la Consola Visual Web).

### 📊 Liquidez y Flujo (Volume / Flow / Depth)
- `/volume` (`/volume flow`) — Liquidez expuesta y rotación real de volumen (en la Consola Visual Web: `/flow` 1h/3h).
- `/depth` (`/depth muro`) — Simulación de slippage y detección de muros de liquidez.
- `/buckets` — Análisis de distribución de liquidez por tramos de 10 minutos.

### 👤 Inteligencia de Participantes (`/merchant`)
- `/merchant` — Menú interactivo (Automation Intel, Market Makers).
- `/merchant auto` — Lista de bots detectados filtrados por el exchange actual.
- `/merchant @usuario` — Perfil forense con **Behavioral Fingerprint**.

### 🧠 Inteligencia Artificial (Opcional)
- `/ia [pregunta]` — **Analista P2P con Google Gemini.** Consultoría estratégica opcional basada en datos reales de mercado (si no hay `GEMINI_API_KEY` configurada o `AI_ENABLED=false`, responde en modo mantenimiento).

### ⏰ Automatización & Alertas
- `/auto [comando] [opciones] [minutos]` — Programa alertas automáticas periódicas.
- `/my_autos` — Lista todas tus tareas programadas.
- `/stop_auto [ID]` — Detiene permanentemente una automatización.
- `/auto_on` / `/auto_off` — Activa o desactiva globalmente tus alertas.

### 👑 Gestión y Estrategia (ADMIN/CSO)
- `/cso` — **Consola CSO.** Dashboard interactivo exclusivo para el administrador.
- `/user` (`/user [id]`) — **Telemetría de Usuarios Beta.** Resumen de comandos usados en Telegram + consultas Web por usuario y perfil detallado (Admin).
- `/announce [mensaje]` — **Difusión Global.** Envío masivo a toda la base de usuarios.
- `/ban` / `/unban [user_id]` — Gestión de acceso a la terminal y revocación de `web_token`.
- `/tier [user_id] [FREE|PRO|WHALE|ADMIN]` — Cambio de nivel de suscripción.
- `/exc [user_id] [dias]` — Asignación de pases VIP temporales.
- `/purge_autos` — Limpieza total de tareas programadas (Mantenimiento).

### 💸 Soporte y Planes
- `/donar` — Información sobre cómo apoyar el desarrollo del proyecto.
- `/planes` — Consulta las ventajas de los niveles Pro y Whale.

## 🏗️ Arquitectura del Sistema

```mermaid
graph TD
    subgraph P2P_Sources
        B[Binance API]
        BY[Bybit REST]
    end

    FACT[exchanges/factory.py] --> B
    FACT --> BY

    W[scripts/run_worker.py] --> FACT
    W --> RAM[core/ram_window.py]
    
    RAM --> CP[Compound Pair Logic: EX_PAIR]

    BOT[services/telegram_bot_main.py] --> HANDLERS[services/telegram/handlers/]
    HANDLERS --> RAM
    HANDLERS --> DB[(p2p_data.db)]
```

## 🚀 Integración de Bybit (v4.6)
La integración de Bybit se ha realizado de forma nativa sin dependencias externas pesadas:
- **Adaptador:** `exchanges/bybit.py` usa `requests` para capturas optimizadas.
- **Normalización:** Los datos de Bybit se mapean al esquema `MarketData` estándar.
- **Detección de Pagos:** Soporte para el mapeo dinámico de métodos de pago (`payments` array).
- **Aislamiento:** Gracias a `Compound Pairs`, las estadísticas de merchants y volumen de Bybit no colisionan con las de Binance.

## 🛠️ Mantenimiento y Migración
Si se desea migrar datos antiguos al nuevo formato de pares compuestos:
1. Ejecutar `python3 migrate_db_to_compound_pairs.py`.
2. El script añadirá automáticamente el prefijo `BINANCE_` a todos los registros históricos existentes.

---
*Desarrollado por FastMoney Systems — Inteligencia de Mercados P2P.*
