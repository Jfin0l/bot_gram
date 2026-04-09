import os
import json
import logging
from services.ai.context import get_user_context

logger = logging.getLogger(__name__)

class AIContextBuilder:
    @staticmethod
    def build_payload(query: str, user_id: str, cost: float) -> dict:
        """
        Arma el payload final combinando:
        1. Reglas estáticas (fundamentals.md).
        2. Estado en RAM (LRU events).
        3. Preferencias o métricas puntuales.
        """
        sys_instruction = "Eres un asistente financiero P2P."
        try:
            # Mantener un fallback safe si la ruta base varía el CWD
            base_path = os.path.join(os.getcwd(), 'knowledge', 'fundamentals.md')
            with open(base_path, 'r', encoding='utf-8') as f:
                sys_instruction = f.read()
        except Exception as e:
            logger.warning(f"AI Builder: No se pudo cargar fundamentals.md ({e})")
            
        ctx_manager = get_user_context(user_id)
        history_events = ctx_manager.get_context_summary()
        
        ctx_text = ""
        if history_events:
            # Compactar y retener solo los últimos 2/3 eventos para ahorrar tokens
            compact = json.dumps(history_events[-3:], separators=(',', ':'), ensure_ascii=False)
            ctx_text = f"DATOS JSON EN RAM:\n{compact}\n\n"
        else:
            ctx_text = "⚠️ REGLA CRITICA: El historial de datos RAM está VACÍO. NO hay metadatos disponibles. Niégate A RESPONDER CUALQUIER ANÁLISIS NUMÉRICO, explica que requieres que se ejecuten los comandos nativos como /spread o /market primero para memorizar el contexto.\n\n"
            
        # Añadir la memoria de chat (Fase 2)
        chat_memory_text = ctx_manager.get_chat_history()
            
        # Bloque unificado tipo "System" para Gemini
        system_block = f"{sys_instruction}\n\n{ctx_text}{chat_memory_text}PREFERENCIAS Usuario:\n- Costo Operativo: {cost}%\n"
        
        return {
            "system": system_block,
            "query": query
        }
