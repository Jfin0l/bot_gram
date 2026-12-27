# AGENTS.md — Reglas de Ingeniería para `bot_gram`

## 1. Contexto del Proyecto
`bot_gram` es una terminal de inteligencia para mercados P2P (Binance y Bybit) en Python (Telegram Bot + FastAPI) con un dashboard en React 18 + Vite + Tailwind CSS. Corre en un VPS con **menos de 1 GB de RAM**.

## 2. Reglas de Oro (Inquebrantables)
- **Memoria RAM (< 300 MB):** Nunca rompas las abstracciones `@dataclass(slots=True)` en `core/ram_window.py` ni retengas datos en memoria más allá de la ventana configurada (3 horas).
- **SQLite sin bloqueos:** Prohibido usar `sqlite3.connect()` directamente fuera de `core/db.py`. Toda lectura/escritura debe pasar por el pool por hilo con modo WAL e `isolation_level=None`.
- **Pares Compuestos:** Respetar siempre el formato `EXCHANGE_ASSET-FIAT` (ej. `BINANCE_USDT-COP`, `BYBIT_USDT-VES`). No hardcodear monedas fuera de `core/app_config.py`.
- **Agnosticismo de Frontend:** El frontend (`frontend/`) solo consume datos de `api/`. No duplicar lógica de cálculo financiero o de microestructura en React.
- **Sin cambios silenciosos:** No instalar nuevas dependencias ni actualizar versiones mayores sin aprobación explícita.
- **Sincronización Multi-Computador (Linux + Windows):** El usuario alterna entre dos equipos. Al iniciar cualquier sesión de trabajo, verificar siempre `git status` y ejecutar `git pull origin master` (si el árbol está limpio) antes de modificar archivos para evitar trabajar sobre una rama desfasada respecto a `origin/master`.

## 3. Estándares de Código y Pruebas
- **Backend (Python):** Ejecutar `pytest -q` antes de dar por terminada cualquier tarea. Ningún test puede depender de archivos locales preexistentes (como `data/p2p_data.db`).
- **Frontend (React/Vite):** El build de producción debe generarse siempre en `frontend/dist/` (alineado con `api/main.py`). No dejar `alert()`, datos mock activos por defecto ni API Keys hardcodeadas.
- **Documentación:** Mantener coherencia entre el código y los `.md` (ej. el proveedor de IA es Google Gemini, no GPT).

## 4. Protocolo de Entrega
Al finalizar cada tarea, reporta siempre:
1. Archivos creados, modificados o eliminados.
2. Resultado exacto de `pytest` (y `npm run build` si se tocó el frontend).
3. Riesgos o efectos secundarios detectados.
4. Realizar commits atómicos locales únicamente tras confirmar que los tests pasan, verificando `git status` para nunca incluir secretos (`.env`), bases de datos (`data/`, `*.db`) ni archivos temporales.
