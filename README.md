# FastMoney Bot P2P — Terminal de Inteligencia P2P v5.0

Terminal analítica de alta precisión para el mercado P2P. Diseñada bajo principios académicos de microestructura de mercado, proporcionando a traders herramientas para la toma de decisiones basada en datos estadísticos.

- 🏗️ **Multi-Exchange Adapter**: Soporte nativo para **Binance P2P** y **Bybit P2P** integrado mediante una arquitectura de fábrica (`ExchangeFactory`).
- 🧠 **RAM Window Optimization**: Gestión eficiente de memoria usando `@dataclass(slots=True)` y retención ajustada a 3 horas.
- 🎯 **Strategic Dashboard v5.0**: Calculadora de beneficios integrada con simulación de posición (POS) en tiempo real basada en profit neto deseado.
- 🔗 **Compound Pairs Architecture**: Sistema de nombres `EXCHANGE_ASSET-FIAT` (ej. `BYBIT_USDT-COP`) que permite el análisis simultáneo y comparativo de múltiples mercados sin colisión de datos.
- 🧵 **Database Connection Pools**: Pool asíncrono seguro que elimina bloqueos (`database is locked`) y consolida escritura a largo plazo cada 10 minutos.
- 📦 **Agnostic & Modular Ingestion**: Un único *scraper* multi-exchange unificado que ahora captura hasta **100 ads** por par para análisis profundo.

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

### 🛠️ Configuración y Mercado
- `/config` — Menú interactivo de Selección de Mercado (Binance/Bybit) y Moneda Base (COP, VES, ARS, CLP).
- `/moneda` — Acceso directo a la configuración de moneda fiat.
- `/tasa` — Tasas oficiales basadas en **Mediana Profunda**. Soporta override: `/tasa bybit`.
- `/ves` / `/cop` / `/ars` / `/clp` — Resumen rápido del par fiat configurado.
- `/disclaimer` — Marco legal y de responsabilidad de la herramienta.

### 📉 Análisis de Spread y Arbitraje
- `/spread` — Menú interactivo de spreads (Top 5, Heatmap, Semanal).
- `/spread bybit 10` — Consulta ad-hoc para un exchange específico.
- `/spread <banco>` — Spread filtrado por método de pago (ej: `/spread bancolombia`).
- `/spread >X.X` — Análisis de viabilidad técnica para rentabilidad.
- `/arbitraje` — Análisis cruzado de oportunidades de compra/venta entre puntas.

### 📊 Liquidez y Flujo (Volume)
- `/volume` — Menú interactivo de volumen (Market Share, Real Flow).
- `/depth` — Menú interactivo de profundidad (Slippage, Muros).
- `/buckets` — Análisis de distribución de liquidez por tramos de volumen.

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
- `/user` — **Ranking de Actividad.** Top 10 de usuarios (Admin).
- `/announce [mensaje]` — **Difusión Global.** Envío masivo a toda la base de usuarios.
- `/ban` / `/unban [user_id]` — Gestión de acceso a la terminal.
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
