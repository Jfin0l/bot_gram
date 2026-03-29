# FastMoney Bot P2P — Terminal de Inteligencia P2P v4.5

Terminal analítica de alta precisión para el mercado P2P. Diseñada bajo principios académicos de microestructura de mercado, proporcionando a traders herramientas para la toma de decisiones basada en datos estadísticos.

- 🏗️ **Multi-Exchange Adapter**: Soporte nativo para **Binance P2P** y **Bybit P2P** integrado mediante una arquitectura de fábrica (`ExchangeFactory`).
- 🧠 **RAM Window Optimization**: Gestión eficiente de memoria usando `@dataclass(slots=True)` y retención ajustada a 3 horas, permitiendo correr en entornos de 1GB RAM.
- 🧵 **Database Connection Pools**: Pool asíncrono seguro vía ThreadingLocal que elimina bloqueos (`database is locked`) y consolida escritura a largo plazo cada 10 minutos.
- 📦 **Agnostic & Modular Ingestion**: Un único *scraper* multi-exchange unificado y bot de Telegram altamente modularizado para fácil mantenimiento.
- 🧱 **Depth Analyzer**: Mapeo de muros de liquidez y detección de Spoofing (>25k USDT).
- 🧭 **Microstructure Engine**: MPI Evolution con detección de Liquidez Fantasma.
- 🤖 **Agent Ready (MCP)**: Servidor nativo para conexión con agentes autónomos.

## 🎓 Fundamentos Metodológicos (Manual del Estudiante)

### 🧭 Market Pressure Index (MPI)
El MPI mide la agresividad competitiva en una escala de 0 a 100 mediante la siguiente ponderación:
- **35% Compresión de Spread (Sc):** Diferencia entre el spread actual y el promedio histórico de 30 días.
- **25% Intensidad de Refresco (Rp):** Frecuencia de cambios de precio por parte de los 10 mejores participantes en 300 segundos.
- **20% Desequilibrio de Liquidez (Li):** Ratio de volumen entre las puntas de compra y venta.
- **20% Resiliencia de Profundidad (Vs):** Capacidad del mercado para absorber órdenes masivas sin deslizamiento excesivo.

### 🧱 Definición de Muro de Liquidez (Liquidity Wall)
Se considera un "Muro" a cualquier orden que cumpla con:
- **Fórmula de Umbral:** $Volumen_{ad} > 3 \times \overline{Volumen}_{top10}$ o un volumen absoluto $> 25,000$ USDT.

### 🌡️ Estado Térmico (Thermal State)
Estandarización de la temperatura del mercado para interpretación rápida:
- **❄️ COLD:** Mercados líquidos, estables, profundos y con baja volatilidad (ideal para arbitraje lento).
- **⚖️ NORMAL:** Condiciones estándar de mercado con equilibrio dinámico entre oferta y demanda.
- **🔥 HOT:** Alta volatilidad, spreads comprimidos y competencia agresiva.

## ✨ Comandos Académicos Destacados
- `/market`: Análisis integral de microestructura y driver principal de precio.
- `/volatilidad`: Cálculo de desviación típica con motor NumPy (Precisión 100%).
- `/depth muro`: Localización técnica de muros con Merchant Fingerprinting.

## 🤖 Comandos Disponibles

### 🛠️ Configuración y Mercado
- `/config` — Menú interactivo de Selección de Mercado y Moneda Base (COP, VES, ARS, CLP).
- `/tasa` — Tasas oficiales basadas en **Mediana Profunda**.
- `/ves` / `/cop` — Resumen rápido del par fiat configurado.

### 📉 Análisis de Spread
- `/spread` — Menú interactivo de spreads (Top 5, Heatmap, Semanal).
- `/spread <banco>` — Spread filtrado por método de pago (ej: `/spread banesco`).
- `/spread >X.X` — Análisis de viabilidad técnica para un umbral de rentabilidad.

### 📊 Liquidez y Flujo (Volume)
- `/volume` — Menú interactivo de volumen (Market Share, Real Flow).
- `/depth` — Menú interactivo de profundidad (Slippage, Muros).

### 👤 ANÁLISIS DE PARTICIPANTES (`/merchant`)
- `/merchant` — Menú interactivo (Automation Intel, Market Makers).
- `/merchant @usuario` — Perfil forense con **Behavioral Fingerprint**.

### ⏰ Automatización & Alertas (Premium v2.2)
- `/auto [comando] [opciones] [minutos]` — Programa alertas automáticas periódicas.
- `/my_autos` — Lista todas tus tareas programadas.
- `/stop_auto [ID]` — Detiene permanentemente una automatización.

### 👑 GESTIÓN Y ESTRATEGIA (ADMIN/CSO)
- `/cso` — **Consola CSO.** Dashboard interactivo exclusiva para el administrador.
- `/user` — **Ranking de Actividad.** Top 10 de usuarios (Admin).
- `/announce [mensaje]` — **Difusión Global.** Envío masivo a toda la base de usuarios.
- `/tier` / `/exc` / `/ban` — Gestión administrativa de privilegios.

## 🏗️ Arquitectura del Sistema

```mermaid
graph TD
    subgraph Exchanges
        B[Binance P2P]
        BY[Bybit P2P]
        OK[OKX P2P]
    end

    FACT[exchanges/factory.py] --> B
    FACT --> BY
    FACT --> OK

    W[scripts/run_worker.py] --> FACT
    W --> RAM[core/ram_window.py]
    W -- "POST /internal" --> API

    BOT[services/telegram_bot_main.py] --> HANDLERS[services/telegram/handlers/]
    HANDLERS --> RAM
    
    API[api/main.py - FastAPI] --> PULSE[api/routers/pulse.py]
    
    DASH[frontend/ - React] -- "GET /pulse" --> API
    
    TG(User Terminal) <--> BOT
    WEB(Web Browser) <--> DASH
```

## 🚀 Escalabilidad y Configuración (Agnostic Data Pipeline)

Desde la v4.5, FastMoney utiliza una arquitectura **Agnostic Multi-currency**. Para agregar nuevos pares o monedas, solo es necesario modificar el archivo central de configuración:

### Cómo agregar una nueva moneda (Ej: MXN):
1.  **`core/app_config.py`**:
    *   Agrega `"USDT-MXN"` a la lista `pares`.
    *   Define los parámetros de captura en `monedas`: `"MXN": {"rows": 20, "page": 3}`.
2.  **`services/telegram_bot_main.py`**:
    *   Agrega el botón interactivo en `cb_exchange` y `cb_menu_router` si deseas visibilidad en menús.
    *   Los comandos `/spread MXN`, `/market MXN`, etc., funcionarán **automáticamente** sin cambios adicionales en el código.

### Notas Metodológicas (v4.5)
- **Agnosticismo de Datos:** El sistema trata cualquier código de 3 letras como un par válido, aplicando automáticamente los modelos MPI y Thermal State sin necesidad de lógica específica por país.
- **Sticky Factor (Retention):** Ratio porcentual calculado como $\frac{Usuarios_{Hoy} \cap Usuarios_{Ayer}}{Usuarios_{Ayer}}$.
- **Revenue Potential Index:** Señal de conversión basada en eventos `LIMIT_USER`.
- **Híbrido UI/UX:** Navega mediante **ReplyKeyboard** (menú persistente) e **InlineKeyboard** (menús de profundidad).
- **Persistencia Binaria:** Base de datos centralizada con rutas absolutas dinámicas.
- **Waitlist Latency:** Tiempo delta entre entrada y promoción del usuario.

## 🚀 Despliegue y Ejecución
1. Configura `.env` con `BOT_TOKEN` y `OWNER_ID`.
2. Ejecuta `./deploy.sh` para levantar los servicios con PM2.

---
*Desarrollado por FastMoney Systems — Inteligencia de Mercados P2P.*
