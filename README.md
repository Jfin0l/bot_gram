# FastMoney Bot P2P — Terminal de Inteligencia P2P v2.2

Terminal avanzada de análisis en tiempo real para el mercado P2P. Diseñada para traders profesionales y agentes de IA, con soporte multi-exchange y métricas de profundidad de mercado. Especializada en **USDT-COP**, **USDT-VES**, **USDT-ARS** y **USDT-BRL**.

## ✨ Características Principales (v2.2)

- **Arquitectura Multi-Exchange (Factory Pattern):** Soporte nativo para Binance con infraestructura lista para Bybit y OKX.
- **Captura Ultra-Rápida:** Ingesta de 100+ anuncios por lado (200+ por par) cada 60 segundos, optimizada para baja latencia.
- **Market Participant Analytics (v2.2):** Seguimiento persistente por ID único (`userNo`). Cálculo de **Automation Likelihood (0-100%)** basado en frecuencia de cambios, persistencia en Top y velocidad de relist.
- **Muros de Liquidez (v2.1):** Identificación automática de soportes y resistencias (walls) en el Top 50 de anuncios.
- **Mapas de Calor (Heatmaps):** Visualización histórica de spreads en bloques de 1 hora convertidos a **zona horaria local**.
- **Análisis de Profundidad (Depth):** Simulación de slippage para órdenes desde $1k hasta $50k filtrado por banco.
- **Monitor de Volumen & Dominancia:** Seguimiento de rotación de capital y **Market Share** por comerciante.
- **Sistema de Automatización (v2.2):** Programación de alertas recurrentes (`/auto`) con persistencia en DB y gestión de niveles de suscripción (SaaS Ready).
- **Donaciones & Premium (v2.3):** Integración con **TTPay (AES-256-ECB/GCM)** para pagos seguros en USDT (TRC20, BEP20, Polygon).
- **Servidor Web Paralelo:** Servidor asistido por **FastAPI** para la gestión de Webhooks en tiempo real y futura API de datos.
- **Persistent Analytics:** Nuevo motor de recolección horaria de spreads para reportes `/spread dia/semana` 100% persistentes.
- **Pipeline Híbrido:** Datos en tiempo real desde **RAM Window** (últimas 6h) y persistencia histórica en **SQLite**.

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

### 📊 Liquidez y Profundidad
- `/volume` — Análisis de liquidez expuesta, ratio de rotación y **Dominancia de Merchants**.
- `/depth` — Simulación de slippage por montos ($1k a $50k).
- `/depth muro` — **NUEVO.** Detalle de muros de liquidez (Posición, Volumen, Precio).
- `/depth <banco>` — **NUEVO.** Profundidad y slippage filtrado por banco específico.

### 👤 ANÁLISIS DE PARTICIPANTES (`/merchant`)
- `/merchant @usuario` — Perfil analítico con **Automation Likelihood Model**, ID único de exchange y análisis de patrones.
- `/merchant auto` — Ranking de probabilidad de automatización basado en comportamiento.
- `/merchant liquid` — Identifica proveedores de liquidez predominantes (Market Makers).
- `/merchant stable` — Rankings por persistencia de spread intradía.

### 📈 Volatilidad y Otros
- `/volatilidad` — Historial de cambios de precio (6h) con interpretación de riesgo.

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

## 🛠️ Notas Metodológicas
- **Lógica de Spread:** Calculado como `((Compra - Venta) / Venta) * 100` (Spread de Mercado / Market Gap).
- **Paginación:** El bot realiza capturas de 100 anuncios por lado (5 páginas de 20 anuncios) para garantizar una muestra estadística válida.
- **Slots Dinámicos:** El sistema gestiona 30 "asientos" de usuarios activos para proteger la integridad del servidor.
- **Persistencia de Datos:** El sistema mantiene un historial detallado de spreads y métricas por **30 días**, garantizando la continuidad de los reportes `/spread dia/semana` incluso tras reinicios.

---
*Desarrollado por FastMoney Systems — Inteligencia de Mercados P2P.*
