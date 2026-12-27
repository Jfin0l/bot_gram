import logging
from services.ai.preprocessor import AIPreprocessor
from services.ai.router import analyze_intent
from services.ai.builder import AIContextBuilder
from services.ai.gemini_client import AI_MAINTENANCE_MESSAGE, get_analyst, is_ai_enabled
from services.ai.postprocessor import AIPostprocessor

logger = logging.getLogger(__name__)

class AIEngine:
    @staticmethod
    async def process_query(query_text: str, user_id: str, default_cost: float) -> tuple[str, str, bool]:
        """
        Orquesta el flujo de ejecución end-to-end de la IA.
        Retorna: (respuesta_texto, intent, is_complex)
        """
        if not is_ai_enabled():
            return (AI_MAINTENANCE_MESSAGE, "ai_disabled", False)

        # 1. Preprocesamiento (Ajuste de Query y Detección Override Costo)
        clean_query, cost = AIPreprocessor.parse(query_text, default_cost)
        
        # 2. Router (Enrutamiento de Contexto Activo/Bypass)
        intent, is_complex = analyze_intent(clean_query)
        if not is_complex:
            logger.info(f"AI Router Bypass: Intent {intent} requires no LLM.")
            return (clean_query, intent, False)
            
        # 3. Builder: Generar payload dinámico
        payload_dict = AIContextBuilder.build_payload(query_text, str(user_id), cost, intent)
        
        # 4. Capa LLM
        analyst = get_analyst()
        raw_response = await analyst.ask(payload_dict)
        
        # 5. Postprocessing (Clean markup)
        final_answer = AIPostprocessor.clean(raw_response)
        
        # 6. Almacenar Historia (Fase 2)
        from services.ai.context import get_user_context
        get_user_context(str(user_id)).add_chat_turn(clean_query, raw_response)
        
        return (final_answer, intent, True)
