# FastMoney Bot P2P — Terminal de Inteligencia P2P v3.5

Terminal analítica de alta precisión para el mercado P2P. Diseñada bajo principios académicos de microestructura de mercado, proporcionando a estudiantes y traders herramientas para la toma de decisiones basada en datos estadísticos.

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
- **Clasificación:**
    - **Orgánico (👤):** Volumen distribuido consistentemente con el perfil del mercante.
    - **Bot-driven (🤖):** Volumen masivo que excede en 5x el promedio, indicando posible intervención algorítmica.

### 🌡️ Estado Térmico (Thermal State)
Estandarización de la temperatura del mercado para interpretación rápida:
- **❄️ COLD:** Mercados líquidos, estables, profundos y con baja volatilidad (ideal para arbitraje lento).
- **⚖️ NORMAL:** Condiciones estándar de mercado con equilibrio dinámico entre oferta y demanda.
- **🔥 HOT:** Alta volatilidad, spreads comprimidos y competencia agresiva (riesgo de guerra de precios).

## ✨ Comandos Académicos Destacados
- `/market`: Análisis integral de microestructura y driver principal de precio.
- `/volatilidad`: Cálculo de desviación típica con motor NumPy (Precisión 100%).
- `/depth muro`: Localización técnica de muros con Merchant Fingerprinting.

## 🛠️ Documentación para Desarrolladores (Technical Suite)

Para profundizar en el funcionamiento interno y la integración de terceros, consulte los siguientes documentos técnicos especializados:

*   📘 **[Arquitectura de Sistema](ARCHITECTURE.md):** Detalles sobre el modelo de multiprocesamiento, gestión de RAM (1GB) y el puente de datos en tiempo real.
*   📡 **[Referencia de API](API.md):** Documentación completa de los endpoints REST y WebSockets para el Dashboard Web.
*   🚀 **[Guía de Despliegue](deploy.sh):** Script de automatización para puesta en producción mediante PM2 y Gunicorn.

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

### 👑 GESTIÓN Y ESTRATEGIA (ADMIN/CSO)
- `/cso` — **Consola de Inteligencia.** Dashboard interactivo con botones para navegar entre:
    - **Resumen:** Estado semanal de retención y volumen de usuarios únicos.
    - **Admin:** Métricas de monetización (Target PRO), tasa de error y latencia de la Waitlist.
    - **Mercado:** Exchanges más consultados y hotspots de comandos.
- `/user` — **Ranking de Actividad.** Genera un Top 10 de usuarios más activos para identificar clientes potenciales o abusadores.
- `/user [user_id]` — **Perfil Analítico Individual.** Auditoría de Tier, comandos frecuentes y actividad en los últimos 7 días.
- `/announce [mensaje]` — **Difusión Global.** Envío masivo de notificaciones oficiales a toda la base de usuarios.
- `/tier [user_id] [PLAN]` — Gestión de niveles de suscripción y límites (`FREE`, `PRO`, `WHALE`, `ADMIN`).
- `/exc [user_id] [dias|admin]` — Creación de excepciones VIP temporales o permanentes con bypass de límites.
- `/ban` / `/unban` — Gestión de lista negra para control total del ecosistema.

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
    W --> RAM[core/ram_window.py]
    W -- "POST /internal" --> API

    BOT[services/telegram_bot_main.py] --> RAM
    
    API[api/main.py - FastAPI] --> PULSE[api/routers/pulse.py]
    
    DASH[frontend/ - React] -- "GET /pulse (Polling)" --> API
    
    TG(User Terminal) <--> BOT
    WEB(Web Browser) <--> DASH
```

## 📂 Organización del Proyecto

- `exchanges/` - Módulos individuales por mercado (Patrón Factory).
- `core/` - Motores de RAM, Base de Datos, Pipeline y Agregador.
- `services/analytics/` - Módulos especializados de análisis (Spread, Volume, Depth, Merchant).
- `services/users/` - Gestión de límites, slots y comportamiento de usuario.
- `adapters/` - Componentes legados de red (en migración a `exchanges/`).

## 🛠️ Notas Metodológicas (v3.5)
- **Real Flow Rotation:** Algoritmo de comparación $O(N)$ que identifica el consumo neto de anuncios estables. Clasifica las desapariciones como "Fully Consumed" bajo heurísticas de persistencia de merchant.
- **Market Pressure Index (MPI):** Calculado mediante una suma ponderada de: Compresión de Spread (35%), Intensidad de Refresco (25%), Desequilibrio de Liquidez (20%) y Resiliencia de Profundidad (20%).
- **Behavioral Fingerprinting:** Utiliza un hash MD5 basado en el comportamiento temporal y volumétrico para identificar patrones recurrentes independientemente del nombre del usuario.
- **Sticky Factor (Retention):** Ratio porcentual calculado como $\frac{Usuarios_{Hoy} \cap Usuarios_{Ayer}}{Usuarios_{Ayer}}$. Mide la recurrencia 24h del servicio.
- **Revenue Potential Index:** Señal de conversión basada en la frecuencia de eventos `LIMIT_USER`. Identifica la demanda insatisfecha que puede ser migrada a planes PRO.
- **Persistencia Binaria:** Implementación de rutas absolutas dinámicas para la DB SQLite, garantizando una única fuente de verdad compartida entre el Bot, el Worker y la API, eliminando la pérdida de datos por cambios en el CWD (Current Working Directory).
- **Waitlist Latency:** Cálculo delta entre el `timestamp` de entrada y el `promoted_at`, permitiendo optimizar el número de asientos (slots) disponibles según la demanda real.

---

## 🚀 Despliegue y Ejecución

### Backend (Bot + API)
Usa el script automatizado para levantar los servicios con PM2:
```bash
chmod +x deploy.sh
./deploy.sh
```

### Frontend (Dashboard Web)
Para iniciar el entorno de desarrollo del dashboard:
```bash
cd frontend
npm install
npm run dev
```

### Seguridad y Configuración
Asegúrate de configurar los siguientes parámetros en tu archivo `.env`:
- `BOT_TOKEN`: Token de Telegram.
- `VITE_API_URL`: URL base para el frontend (ej: `http://localhost:8000`).
- `INTERNAL_API_KEY`: Clave secreta para comunicación interna (por defecto: `fastmoney_dashboard_v3`).

## 📝 Memoria del Proyecto (Log de Desarrollo)

### v3.2 (Actual) - Estabilización VPS & Sync 
- **Sincronización Inter-Proceso**: Implementación de un puente HTTP interno (`/pulse/internal`) para transferir estados de RAM entre el worker de ingesta y la API web en tiempo real.
- **Refactor de Red**: Transición de WebSockets a **High-Frequency Polling** en el frontend para garantizar visibilidad a través de firewalls corporativos y NATs de VPS.
- **Arquitectura ASGI**: Migración del middleware de seguridad a pure ASGI para evitar latencias en peticiones concurrentes.
- **Optimización de Build**: Automatización completa del build de React dentro del ciclo de vida de `deploy.sh`.

### v3.2 (Roadmap)
- **Multi-Exchange**: Activación de adapters para Bybit y OKX.
- **Forense Avanzado**: Detección de colusión entre participantes (Wash Trading/Spoofing).
- **Integración IA**: Agente autónomo para toma de decisiones basado en los deltas de Real Flow.

---
*Desarrollado por FastMoney Systems — Inteligencia de Mercados P2P.*
