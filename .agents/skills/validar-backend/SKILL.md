---
name: validar-backend
description: Checklist accionable para validar el backend Python de bot_gram antes de entregar cambios (pytest, uso del pool SQLite en core/db.py, imports y reglas de AGENTS.md).
---

# Validar Backend (`bot_gram`)

Ejecuta estos pasos desde la raíz del repositorio antes de cerrar cualquier tarea que toque Python (`core/`, `api/`, `services/`, `scripts/`, `tests/`).

## 1. Suite de pruebas aislada (`pytest`)
Ejecuta las pruebas unitarias y confirma que pasen sin depender de `data/p2p_data.db`:
```powershell
pytest -q
```
- Criterio: **0 fallos** y sin warnings inesperados de ingesta (`FlowEngine`).
- Confirma que ningún test escriba en `data/p2p_data.db` (deben aislarse con `tmp_path` o mocks).

## 2. Auditoría de `sqlite3.connect` (Regla de Oro SQLite)
Verifica que no existan llamadas directas a `sqlite3.connect(` fuera de `core/db.py`:
```powershell
Get-ChildItem -Recurse -Include *.py | Where-Object { $_.FullName -notmatch '\\core\\db\.py$' -and $_.FullName -notmatch '\\(venv|\.venv)\\' } | Select-String -Pattern 'sqlite3\.connect\s*\('
```
- Criterio: **0 coincidencias** en módulos productivos (`core/`, `api/`, `services/`, `scripts/`). Toda operación debe usar `db.get_db_connection()` sin cerrar la conexión del pool por hilo.

## 3. Comprobación de sintaxis e imports
Verifica compilación e importación limpia de los módulos principales:
```powershell
python -B -m compileall -q core api services scripts tests
python -B -c "import core.db, core.ram_window, core.detectors.merchant_intel, api.main"
```
- Criterio: código de salida `0` sin `ImportError` ni `SyntaxError`.

## 4. Verificación rápida de memoria (VPS < 1 GB RAM)
Confirma que `core/ram_window.py` mantiene `@dataclass(slots=True)` en sus modelos (`Ad`, `Snapshot`) y que no se agregaron dependencias nuevas sin aprobación.
