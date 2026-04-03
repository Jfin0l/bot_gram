# FastMoney — Metodología de Microestructura P2P (v5.0)

Este documento detalla la lógica científica detrás de la Terminal FastMoney, diseñada para ser agnóstica a la moneda y el exchange.

## 1. Agnosticismo de Datos (Universal Core)

La terminal opera bajo el principio de **Abstracción de Símbolo**. No existen condicionales internos para COP, VES o CLP en los motores de cálculo. Cualquier par inyectado en la `RAMWindow` (ej. `USDT-TRY`, `USDT-NGN`) es procesado bajo los mismos modelos matemáticos.

### 1.1 Ingesta, Normalización y Defense System (v4.5)
1.  **Scraping & Rate Limit Defense:** El worker consulta la liquidez del mercado a intervalos fijos y relajados de **60 segundos** (`ingest_interval`). Esto nos nutre de un flujo casi en tiempo real para el modelo predictivo, pero matemáticamente asegura **nunca** activar los limitadores de tráfico ("API Bans" o HTTP 429) de Binance u otros exchanges, pues el consumo de cuota de red es minúsculo en comparación con herramientas arcaicas.
2.  **Storage Conservador:** Mientras el modelo en RAM vive minuto a minuto, el volcado a la base de datos histórica (`snapshot_interval`) se ejecuta apenas **cada 10 minutos** usando un Thread Pool. Esto salva el disco I/O de cuellos de botella (`database is locked`) y detiene la explosión de memoria.
3.  **Ad Object Optimizados:** Cada anuncio se convierte en un objeto estándar (`price`, `quantity`, `side`, etc.) forzado por `@dataclass(slots=True)`, matando por completo la costosa asignación de diccionarios subyacentes de Python, reduciendo el peso de lectura drásticamente.
4.  **RAM Window:** Se almacenan únicamente las últimas **3 horas** operativas (`RAM_WINDOW_HOURS`) usando búferes circulares de alta velocidad (Deque). Captura una profundidad de hasta **100 anuncios** por lado.

---

## 2. Market Pressure Index (MPI) - v4.2 Evolution

El MPI es el "termómetro" de la competencia. Se calcula sobre los últimos 60 minutos de datos mediante 5 pilares normalizados (0-1):

### A. Compresión de Spread (Sc)
...
### E. Ghost Liquidity Penalty (v4.2)
Penalización de **15 puntos** si el motor detecta **Spoofing**: Muros de $>25,000$ USDT que desaparecen sin rastro de consumo (anuncio cancelado justo antes de ser alcanzado).
Mide qué tan cerca están las puntas de compra y venta comparado con su promedio histórico.
*   **Lógica:** Si el spread actual es < 50% del promedio del día, indica una guerra de precios inminente.

### B. Intensidad de Refresco (Rp)
Mide la velocidad de cambio de precios por parte de los Top 10 Merchants.
*   **Lógica:** Si 5 merchants cambian su precio en < 60 segundos, la "presión de refresco" aumenta al máximo.

### C. Desequilibrio de Liquidez (Li)
Mide el ratio de volumen (Buy/Sell) en los primeros 5 bloques del libro.
*   **Lógica:** Un ratio > 3x indica que un lado del mercado está "muriendo" o siendo absorbido agresivamente.

### D. Resiliencia de Profundidad (Vs)
Calcula el **Slippage Real** para una orden de $10,000 USD.
*   **Lógica:** Un slippage > 0.5% penaliza el score de salud del mercado.

---

## 3. Real Flow Rotation (v3.1)

Es la métrica más valiosa para el trader. A diferencia del volumen estático (anuncios puestos), el **Flow** mide el volumen **ejecutado**.

1.  **Snapshot Diff:** Comparamos el `Snapshot_T` con el `Snapshot_T-1`.
2.  **Price Delta Filter:** Si el precio de un anuncio se mantiene estable pero su volumen disminuye, el sistema lo registra como **Consumo/Rotación**.
4. **Inventory Tracking:** Si un anuncio desaparece pero el mercante sigue activo con otro precio, se asume **Ejecución Total**.

### 3.1 Segmentación de flujo por Ticket (v4.2)
Clasifica el flujo real entre:
*   **RETAIL**: Operaciones $<500$ USDT (Remesas).
*   **INSTITUTIONAL**: Operaciones $>5,000$ USDT (Arbitraje de gran capital).

---

## 4. Effective Depth Velocity (EDV) - v5.0

Segmentación del Order Book para encontrar el `Optimal_Rank`:
*   **Rango A (1-10):** Alta competitividad, baja latencia.
*   **Rango B (11-40):** Liquidez estable, menor presión de refresco.
*   **Rango C (41-100):** Profundidad de reserva para estrategias de alto margen.

---

## 5. Strategic Positioning Logic (v5.0)

El nuevo motor táctico permite al Merchant simular su posición (POS) ideal:

1.  **Cálculo de Spread Bruto (Gross):** Se calcula el diferencial entre el anuncio de compra (Merchant vende) y venta (Merchant compra) en cada rango de profundidad:
    $$Gross\_Spread = \frac{Sell\_Price - Buy\_Price}{Buy\_Price} \times 100$$
2.  **Cálculo de Beneficio Neto (Net):** Resta los costos operativos (incluyendo comisiones de exchange y spread bancario):
    $$Net\_Profit = Gross\_Spread - Op\_Cost\%$$
3.  **Búsqueda de Posición (POS):** Itera linealmente por los primeros **100 anuncios** hasta encontrar la primera posición donde $Net\_Profit \geq Target\_Spread$.

---

## 6. Clasificación de Participantes (Fingerprinting)

El sistema identifica a los competidores mediante su comportamiento:

*   **BOTS (Automation Score > 80%):** Se detectan por cambios de precio en milisegundos tras un movimiento de la punta.
*   **Market Makers (Liquidity Providers):** Usuarios que mantienen un volumen acumulado > 100k USDT en el Top 20 por más de 12 horas.
*   **Snipers:** Usuarios que solo aparecen cuando el spread supera un umbral de rentabilidad específico.

---

## 5. Escalabilidad (Guía para el Desarrollador)

Para escalar la terminal a un nuevo mercado:

1.  **Config:** `app_config.py` -> Añadir par a `pares` y `monedas`.
2.  **Mapeo:** `notifier.py` -> Añadir bandera ISO para el nuevo código de fiat.
3.  **UI:** `telegram_bot_main.py` -> (Opcional) Añadir botones interactivos para acceso rápido en el teclado.

---
*Metodología Auditada v4.5 — FastMoney Systems.*
