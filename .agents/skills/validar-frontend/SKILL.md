---
name: validar-frontend
description: Checklist accionable para validar el frontend React/Vite de bot_gram antes de entregar cambios (build en frontend/dist/, detección de mocks/typos/secretos y alineación de endpoints con api/main.py).
---

# Validar Frontend (`bot_gram`)

Ejecuta estos pasos antes de cerrar cualquier tarea que toque `frontend/` o los contratos HTTP/WebSocket en `api/`.

## 1. Build de producción hacia `frontend/dist/`
Desde `frontend/`, ejecuta lint y compilación de producción:
```powershell
Set-Location frontend
npm run lint
npm run build
Test-Path .\dist\index.html
```
- Criterio: `npm run build` termina con código `0` y genera `frontend/dist/index.html` y `frontend/dist/assets/` (ruta esperada por `api/main.py` en `frontend_dist`).

## 2. Detección de `alert()`, mocks, API Keys hardcodeadas y typos
Escanea `frontend/src/` en busca de deuda técnica prohibida por `AGENTS.md`:
```powershell
Get-ChildItem -Path frontend\src -Recurse -Include *.js,*.jsx | Select-String -Pattern 'alert\(|useMock|X-API-KEY|fastmoney_dashboard|VPS_DIGITAL_OCEAN|RENTABILIDADA|Cach Proyectado'
```
- Criterio: sin `alert()`, sin mocks activos por defecto, sin API Keys hardcodeadas y sin typos visibles en producción.

## 3. Validación de endpoints frente a `api/`
Extrae las rutas consumidas por el frontend y contrástalas con los routers y whitelist del backend:
```powershell
Get-ChildItem -Path frontend\src -Recurse -Include *.js,*.jsx | Select-String -Pattern '/api/'
Get-ChildItem -Path api -Recurse -Include *.py | Select-String -Pattern '@router\.(get|post|put|delete|websocket)|@app\.(get|post|websocket)|is_public_api'
```
- Criterio: cada endpoint REST/WebSocket llamado desde `frontend/src/` existe en `api/routers/`, coincide en parámetros de consulta y cumple la política de `api/middleware.py`.
- Confirmar que el frontend no duplica lógica de cálculo financiero o microestructura propia de `core/` o `services/analytics/`.
