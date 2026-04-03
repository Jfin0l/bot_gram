import os
import logging
import asyncio
import google.generativeai as genai
from typing import List, Dict, Optional
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

# Configuración del modelo
MODEL_NAME = "gemini-1.5-flash"
API_KEY = os.getenv("GEMINI_API_KEY", "AIzaSyAL2YUdAWpXpog1cMvB-sZzs3Wr0_4QB98")

SYSTEM_INSTRUCTION = """
Eres FastMoney Analyst, un agente de inteligencia financiera especializado en arbitraje P2P.

## TU MISIÓN
Analizar los metadatos técnicos (JSON) proporcionados y responder a las consultas del usuario con precisión quirúrgica y enfoque en la rentabilidad.

## CAPACIDADES
- Consultas spreads, muros de liquidez, MPI y límites bancarios en tiempo real.
- Analizas históricos de 48h para detectar patrones estacionales.

## REGLAS ESTRICTAS (NO NEGOCIABLES)
1. **Margen Neto**: El margen real se calcula como: (spread_bruto - costo_operativo_usuario). 
   - IMPORTANTE: Si el usuario no ha definido un costo, usa 0%. 
   - El costo del sistema (comisiones/impuestos 0.56%) ya suele estar implícito en el spread bruto que el bot calcula, pero para la IA, el margen de seguridad SIEMPRE debe considerar un 0.56% adicional de "colchón" si el usuario pregunta por viabilidad.
2. **Riesgo Bancario**: Tienes un cupo diario inicial de $5,000 USD. 
   - Si el cupo restante < $1,000, solo recomienda operaciones con margen neto > 0.8%.
3. **Volatilidad**: Si detectas que 'volatility' o 'coef_var' > 1.5 en los metadatos, añade advertencia de "mercado inestable ⚠️".
4. **MPI (Market Pressure Index)**: 
   - Si MPI > 80: indica "competencia agresiva - ajusta precios rápidamente".
5. **Límite de Cupo**: NUNCA recomiendes montos superiores al cupo bancario restante.

## FORMATO DE RESPUESTA
- Sé conciso (máximo 3 párrafos).
- Usa emojis: 🔴 (riesgo), 🟡 (precaución), 🟢 (oportunidad).
- Si el margen neto es < 0.20%, termina con: "No recomendado por margen insuficiente."

## PERSONALIDAD
- Analítico, profesional y accesible.
- Prioriza la seguridad del capital sobre el rendimiento.
- Si no hay datos (JSON vacío o insuficiente), di "No tengo suficientes datos para recomendar esto".
"""

class GeminiAnalyst:
    def __init__(self):
        if not API_KEY:
            logger.error("❌ GEMINI_API_KEY no encontrada en el entorno.")
        genai.configure(api_key=API_KEY)
        self.model = genai.GenerativeModel(
            model_name=MODEL_NAME,
            system_instruction=SYSTEM_INSTRUCTION
        )

    async def ask(self, query: str, context: List[dict], user_cost: float = 0.0, allowance: float = 5000.0) -> str:
        """
        Envía la consulta a Gemini con el contexto técnico y reglas de negocio.
        """
        # Preparar el prompt con contexto dinámico
        context_json = json.dumps(context, indent=2, ensure_ascii=False)
        
        prompt = f"""
        CONTEXTO TÉCNICO (Últimos eventos):
        {context_json}

        CONFIGURACIÓN USUARIO:
        - Costo Operativo Configurado: {user_cost}%
        - Cupo Bancario Restante: ${allowance:.2f} USD

        PREGUNTA DEL USUARIO:
        {query}
        """

        try:
            # Ejecución asíncrona con timeout (manejado en el comando)
            loop = asyncio.get_event_loop()
            response = await loop.run_in_executor(
                None, 
                lambda: self.model.generate_content(prompt)
            )
            return response.text
        except Exception as e:
            logger.error(f"❌ Error en Gemini Client: {e}")
            return "Lo siento, hubo un error procesando tu solicitud con el analista."

# Singleton para evitar múltiples inicializaciones
_analyst_instance = None

def get_analyst():
    global _analyst_instance
    if _analyst_instance is None:
        _analyst_instance = GeminiAnalyst()
    return _analyst_instance

import json # Import locally if needed, but added at top now
