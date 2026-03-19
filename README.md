# FastMoney Bot P2P — Terminal de Inteligencia P2P v3.1

Terminal avanzada de análisis en tiempo real para el mercado P2P. Diseñada para traders profesionales y agentes de IA, con soporte multi-exchange y métricas de microestructura. Especializada en **USDT-COP**, **USDT-VES**, **USDT-ARS** y **USDT-BRL**.

## ✨ Características Principales (v3.1 - The Intelligence Era)

- **Real Flow Rotation (v3.1):** Motor de análisis de flujo transaccional real. Calcula el consumo de liquidez mediante deltas de `surplusAmount` entre snapshots consecutivos de 100+ anuncios por lado.
- **Market Pressure Index (MPI):** Motor de microestructura que calcula la agresividad de la competencia (0-100) basándose en compresión de spread, intensidad de refresco de precios y desequilibrio de liquidez.
- **Behavioral Fingerprinting:** Identificación de participantes mediante huellas digitales técnicas (Hash). Análisis de **Refresh Interval** promedio y patrones de dispersión de volumen.
- **Ad Lifecycle Tracking:** Seguimiento individual del ciclo de vida de cada anuncio (Ad ID), registrando cambios de precio y persistencia temporal para detectar estrategias algorítmicas.
- **Event-Driven Observer:** Sistema de monitoreo en tiempo real que detecta "Liquidity Walls" anómalos (>3 desviaciones estándar) y emite alertas internas de microestructura.
- **Pipeline de Alta Concurrencia:** Uso de **SQLite WAL Mode** para persistencia de anuncios individuales sin afectar la latencia de ingestión en RAM.

## 🤖 Comandos Disponibles

### 🛠️ Configuración y Mercado
- `/config` — Menú interactivo de Selección de Mercado y Moneda Base (COP, VES, ARS, BRL).
- `/tasa` — Tasas oficiales basadas en **Mediana Profunda**.
- `/ves` / `/cop` — Resumen rápido del par fiat configurado.

### 📉 Análisis de Spread
- `/spread` — Promedio de las mejores 5 posiciones del mercado actual.
- `/spread dia` — Mapa de calor de las últimas 24 horas (bloques de 1h).
- `/spread semana` — Análisis comparativo de spread por día de la semana.
- `/spread <banco>` — Spread filtrado por método de pago (ej: `/spread banesco`, `/spread bancolombia`).
- `/spread >X.X` — Análisis de viabilidad técnica para un umbral de rentabilidad.

### 📊 Liquidez y Flujo (Volume)
- `/volume` — Análisis estático de liquidez expuesta y dominancia de mercado (Market Share).
- `/volume flow` — **NUEVO (v3.1).** Análisis de flujo real. Muestra la rotación efectiva, velocidad de consumo (USDT/min) y distribución por bloques de posición.
- `/depth` — Simulación de slippage por montos ($1k a $50k).
- `/depth muro` — **NUEVO.** Detalle de muros de liquidez (Posición, Volumen, Precio).
- `/depth <banco>` — **NUEVO.** Profundidad y slippage filtrado por banco específico.

### 👤 ANÁLISIS DE PARTICIPANTES (`/merchant`)
- `/merchant @usuario` — Perfil forense con **Behavioral Fingerprint**, Similarity Pattern y análisis de refresco de precios.
- `/merchant auto` — Ranking de probabilidad de automatización (Automation Likelihood Model).
- `/merchant liquid` — Identifica proveedores de liquidez predominantes (Market Makers).
- `/merchant stable` — Rankings por persistencia de spread intradía.

### 📈 Microestructura y Volatilidad
- `/market` — **NUEVO.** Market Pressure Index (MPI). Mide la agresividad competitiva y el estado térmico del mercado.
- `/volatilidad` — Historial de cambios de precio (6h) con interpretación de varianza estadística.

### ⏰ Automatización & Alertas (Premium v2.2)
- `/auto [comando] [opciones] [minutos]` — Programa alertas automáticas periódicas.
  - **Requisito:** Mínimo 30 minutos entre ejecuciones.
  - **Ejemplo:** `/auto spread banesco 60` (Recibirás el spread de Banesco cada hora).
  - **Ejemplo:** `/auto depth 30` (Alerta de profundidad general cada 30 min).
- `/my_autos` — Lista todas tus tareas programadas con su ID único y última ejecución.
- `/stop_auto [ID]` — Detiene permanentemente una automatización (ej: `/stop_auto 12`).

### 👑 Gestión de Usuarios (Admin Only)
- `/cso` — **Dashboard Estratégico.** Resumen de retención, escasez de cupos y diagnóstico de viabilidad comercial del bot.
- `/tier [user_id] [PLAN]` — Cambia el nivel de privilegios y límites de un usuario.
  - `FREE`: 1 Automatización activa.
  - `PRO`: 3 Automatizaciones activas.
  - `WHALE`: 10 Automatizaciones activas.
  - `ADMIN`: 999 Automatizaciones (VIP).
- `/exc [user_id] [dias|admin]` — Crea una excepción VIP temporal o permanente.
  - `/exc 12345 3` (Acceso total por 3 días).
  - `/exc 12345 admin` (Acceso total permanente).
- `/ban` / `/unban` — Gestión de lista negra para prevenir abuso de recursos.

## 🏗️ Arquitectura del Sistema

```mermaid
graph TD
    subgraph Exchanges
        B[Binance P2P]
        BY[Bybit P2P ⏳]
        OK[OKX P2P ⏳]
    end

    FACT[exchanges/factory.py] --> B
    FACT --> BY
    FACT --> OK

    W[scripts/run_worker.py] --> FACT
    W --> RAM[core/ram_window.py - 100+ Ads/Snap]
    W --> DB[core/db.py - SQLite History]
    
    RAM --> AGG[core/aggregator.py]
    AGG --> METRICS[(market_metrics_history)]
    
    BOT[services/telegram_bot_main.py] --> RAM
    BOT --> DB
    BOT --> PREFS[(user_preferences)]
    
    TG(User Terminal) <--> BOT
```

## 📂 Organización del Proyecto

- `exchanges/` - Módulos individuales por mercado (Patrón Factory).
- `core/` - Motores de RAM, Base de Datos, Pipeline y Agregador.
- `services/analytics/` - Módulos especializados de análisis (Spread, Volume, Depth, Merchant).
- `services/users/` - Gestión de límites, slots y comportamiento de usuario.
- `adapters/` - Componentes legados de red (en migración a `exchanges/`).

## 🛠️ Notas Metodológicas (v3.1)
- **Real Flow Rotation:** Algoritmo de comparación $O(N)$ que identifica el consumo neto de anuncios estables. Clasifica las desapariciones como "Fully Consumed" bajo heurísticas de persistencia de merchant.
- **Market Pressure Index (MPI):** Calculado mediante una suma ponderada de: Compresión de Spread (35%), Intensidad de Refresco (25%), Desequilibrio de Liquidez (20%) y Resiliencia de Profundidad (20%).
- **Behavioral Fingerprinting:** Utiliza un hash MD5 basado en el comportamiento temporal y volumétrico para identificar patrones recurrentes independientemente del nombre del usuario.
- **Persistencia de Datos:** Historial de spreads (30 días), historial de anuncios `ad_lifecycle` (7 días) y búfer de flujo real (1 hora).
- **Neutralidad Analítica:** Todo el sistema evita juicios de valor, limitándose a descripciones estadísticas y modelos probabilísticos.

---
*Desarrollado por FastMoney Systems — Inteligencia de Mercados P2P.*
