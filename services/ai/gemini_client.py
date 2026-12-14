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
AI_MAINTENANCE_MESSAGE = (
    "🛠️ <b>Módulo de IA en mantenimiento</b>\n\n"
    "El asistente de IA no está disponible temporalmente. "
    "Puedes seguir usando comandos en tiempo real como "
    "<code>/TASA</code>, <code>/spread</code>, <code>/volume</code>, "
    "<code>/depth</code> o <code>/market</code>."
)


def get_api_key() -> str:
    return (os.getenv("GEMINI_API_KEY") or "").strip()


def is_ai_enabled() -> bool:
    flag = (os.getenv("AI_ENABLED", "true") or "").strip().lower()
    if flag in ("0", "false", "no", "off"):
        return False
    return bool(get_api_key())


class GeminiAnalyst:
    def __init__(self):
        pass

    async def ask(self, payload_dict: dict) -> str:
        """
        Punto de entrada Agnóstico.
        Recibe un diccionario con las directivas preparadas por el ContextBuilder 
        y transita hacia Gemini REST API (HTTPX).
        """
        if not is_ai_enabled():
            return AI_MAINTENANCE_MESSAGE
        api_key = get_api_key()

        # Estructura del payload según Google AI Studio
        payload = {
            "contents": [
                {
                    "parts": [
                        {"text": f"{payload_dict.get('system', '')}\n\nUSUARIO: {payload_dict.get('query', '')}"}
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
