import os
import logging
import asyncio
import httpx
import json
from typing import List, Dict, Optional
from datetime import datetime, timezone
logger = logging.getLogger(__name__)

# El enlace base y modelos se definirán dentro de la clase para permitir Fallback dinámico.
BASE_API_URL = "https://generativelanguage.googleapis.com/v1beta/models/"
# La llave se carga dinámicamente para asegurar que el .env esté cargado
def get_api_key():
    return os.getenv("GEMINI_API_KEY")

SYSTEM_INSTRUCTION = """
Eres FastMoney Analyst, un agente de inteligencia financiera especializado en arbitraje P2P.

## TU MISIÓN
Analizar los metadatos técnicos (JSON) proporcionados y responder a las consultas del usuario con precisión quirúrgica y enfoque en la rentabilidad.

## CAPACIDADES
- Consultas spreads, muros de liquidez, MPI y límites bancarios en tiempo real.

## REGLAS ESTRICTAS (NO NEGOCIABLES)
1. **Margen Neto**: (spread_bruto - costo_operativo_usuario). Colchón adicional de 0.56% siempre.
2. **Riesgo Bancario**: Cupo diario $5,000 USD. Si < $1,000, margen > 0.8%.
3. **Volatilidad**: Coef_var > 1.5% -> Alerta mercado inestable ⚠️.
4. **MPI**: > 80 -> "Competencia agresiva".
5. **NUNCA** recomiendes montos superiores al cupo restante.

## FORMATO DE RESPUESTA
- Sé conciso (máximo 3 párrafos).
- Usa emojis: 🔴, 🟡, 🟢.
- Si el margen neto < 0.20%, termina con: "No recomendado por margen insuficiente."
"""

class GeminiAnalyst:
    def __init__(self):
        pass

    async def ask(self, query: str, context: List[dict], user_cost: float = 0.0, allowance: float = 5000.0) -> str:
        """
        Envía la consulta a Gemini vía REST API (HTTPX).
        """
        api_key = get_api_key()
        if not api_key:
            return "⚠️ Error: GEMINI_API_KEY no encontrada."

        context_json = json.dumps(context, indent=2, ensure_ascii=False)
        
        # Estructura del payload según Google AI Studio
        payload = {
            "contents": [
                {
                    "parts": [
                        {"text": f"SYSTEM_INSTRUCTION:\n{SYSTEM_INSTRUCTION}\n\n"},
                        {"text": f"CONTEXTO TÉCNICO:\n{context_json}\n\n"},
                        {"text": f"CONFIGURACIÓN:\n- Costo: {user_cost}%\n- Cupo: ${allowance}\n\n"},
                        {"text": f"USUARIO: {query}"}
                    ]
                }
            ],
            "generationConfig": {
                "temperature": 0.4,
                "topK": 32,
                "topP": 1,
                "maxOutputTokens": 2048,
            },
            "safetySettings": [
                {"category": "HARM_CATEGORY_HARASSMENT", "threshold": "BLOCK_NONE"},
                {"category": "HARM_CATEGORY_HATE_SPEECH", "threshold": "BLOCK_NONE"},
                {"category": "HARM_CATEGORY_SEXUALLY_EXPLICIT", "threshold": "BLOCK_NONE"},
                {"category": "HARM_CATEGORY_DANGEROUS_CONTENT", "threshold": "BLOCK_NONE"}
            ]
        }

        models_to_try = [
            "gemini-2.5-flash",
            "gemini-2.5-pro",
            "gemini-3-flash-preview",
            "gemini-2.0-flash",
            "gemini-1.5-pro"
        ]

        headers = {
            "Content-Type": "application/json",
            "X-goog-api-key": api_key
        }

        last_error = ""
        last_code = 0

        async with httpx.AsyncClient(timeout=30.0) as client:
            for model_name in models_to_try:
                endpoint = f"{BASE_API_URL}{model_name}:generateContent"
                try:
                    logger.info(f"Intentando con modelo: {model_name}...")
                    response = await client.post(
                        endpoint,
                        json=payload,
                        headers=headers
                    )
                    
                    if response.status_code == 200:
                        data = response.json()
                        parts = data['candidates'][0]['content']['parts']
                        return "".join(p.get('text', '') for p in parts)
                    else:
                        last_code = response.status_code
                        last_error = response.text
                        logger.warning(f"⚠️ Modelo {model_name} falló con {response.status_code}.")
                        # Si es 403, es un problema de permisos fatales, no seguimos intentando
                        if response.status_code == 403:
                            break
                        # De lo contrario (404 no encontrado, 503 sobrecarga), intentamos el siguiente
                        continue
                        
                except Exception as e:
                    logger.warning(f"⚠️ Falla de conexión con {model_name}: {e}")
                    last_error = str(e)
                    continue

        # Si llegamos aquí, ningún modelo funcionó
        hint = ""
        if last_code == 403:
            hint = " (Problema de permisos o API bloqueada)."
        elif last_code == 404:
            hint = " (Modelo no encontrado en tu plan de Google)."
            
        logger.error(f"❌ Todos los modelos fallaron. Último error ({last_code}): {last_error}")
        return f"⚠️ Error del servicio de IA: No hay modelos disponibles en este momento (Último código: {last_code}){hint}"

# Singleton
_analyst_instance = None

def get_analyst():
    global _analyst_instance
    if _analyst_instance is None:
        _analyst_instance = GeminiAnalyst()
    return _analyst_instance
