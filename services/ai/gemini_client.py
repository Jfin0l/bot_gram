import os
import logging
import asyncio
import httpx
import json
from typing import List, Dict, Optional
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

# Configuración del modelo vía REST API para máxima compatibilidad
API_URL = "https://generativelanguage.googleapis.com/v1beta/models/gemini-flash-latest:generateContent"
# La llave se carga dinámicamente para asegurar que el .env esté cargado
def get_api_key():
    return os.getenv("GEMINI_API_KEY", "AIzaSyAL2YUdAWpXpog1cMvB-sZzs3Wr0_4QB98")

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
                "maxOutputTokens": 1024,
            }
        }

        headers = {
            "Content-Type": "application/json",
            "X-goog-api-key": api_key
        }

        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                response = await client.post(
                    API_URL, # No key in URL
                    json=payload,
                    headers=headers
                )
                
                if response.status_code == 200:
                    data = response.json()
                    return data['candidates'][0]['content']['parts'][0]['text']
                else:
                    error_msg = response.text
                    logger.error(f"❌ Error API Gemini ({response.status_code}): {error_msg}")
                    # Si recibimos un 403, intentamos dar una pista al usuario
                    hint = ""
                    if response.status_code == 403:
                        hint = " (Es posible que tu API Key no tenga habilitada la API de Gemini en Google Cloud Console o esté restringida por IP/Región)."
                    return f"⚠️ Error del servicio de IA: Código {response.status_code}{hint}"
                    
        except Exception as e:
            logger.error(f"❌ Excepción en Gemini REST Client: {e}")
            return "Lo siento, hubo un error de conexión con el analista."

# Singleton
_analyst_instance = None

def get_analyst():
    global _analyst_instance
    if _analyst_instance is None:
        _analyst_instance = GeminiAnalyst()
    return _analyst_instance
