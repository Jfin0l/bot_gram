import json
import logging
from collections import deque
from datetime import datetime, timezone, timedelta
from typing import Dict, List, Optional

logger = logging.getLogger(__name__)

# Configuración de límites y contexto
MAX_CONTEXT_EVENTS = 10
DAILY_ALLOWANCE_USD = 5000.0

class UserAIContext:
    """
    Gestiona el contexto volátil (RAM) de un usuario para la IA.
    Mantiene los últimos eventos técnicos y el cupo bancario diario.
    """
    def __init__(self, user_id: str):
        self.user_id = user_id
        self.events = deque(maxlen=MAX_CONTEXT_EVENTS)
        self.chat_history = deque(maxlen=3) # Fase 2: Conservar los ultimos 3 intercambios
        self.allowance_usd = DAILY_ALLOWANCE_USD
        self.last_reset = datetime.now(timezone.utc).date()

    def _check_reset(self):
        """Reinicia el cupo si es un nuevo día."""
        today = datetime.now(timezone.utc).date()
        if today > self.last_reset:
            self.allowance_usd = DAILY_ALLOWANCE_USD
            self.last_reset = today
            logger.info(f"🔄 Cupo IA reiniciado para usuario {self.user_id}")

    def add_event(self, data: dict):
        """Añade un evento técnico al contexto, sanitizando para seguridad."""
        self._check_reset()
        # Solo permitimos diccionarios planos o con anidación simple para evitar payloads pesados
        try:
            # Re-serializamos y parseamos para asegurar que es JSON limpio 
            # y desconectado de cualquier objeto de memoria original.
            clean_data = json.loads(json.dumps(data))
            clean_data["_timestamp"] = datetime.now(timezone.utc).isoformat()
            self.events.append(clean_data)
        except Exception as e:
            logger.error(f"❌ Error sanitizando evento para IA: {e}")

    def consume_allowance(self, amount: float) -> bool:
        """Resta monto del cupo. Retorna True si fue exitoso."""
        self._check_reset()
        if amount <= self.allowance_usd:
            self.allowance_usd -= amount
            return True
        return False

    def get_context_summary(self) -> List[dict]:
        """Retorna la lista de eventos para el prompt de la IA."""
        self._check_reset()
        return list(self.events)

    def add_chat_turn(self, query: str, response: str):
        """Fase 2: Añade un intercambio de chat al caché."""
        self.chat_history.append({
            "timestamp": datetime.now(timezone.utc).timestamp(),
            "query": query,
            "response": response
        })

    def get_chat_history(self) -> str:
        """Fase 2: Recupera la historia de chat descartando los mayores de 45 minutos."""
        # Se desechan iteraciones mayores a 45 minutos (45 * 60 segundos)
        cutoff_time = datetime.now(timezone.utc).timestamp() - 2700
        
        valid_turns = [t for t in self.chat_history if t["timestamp"] >= cutoff_time]
        self.chat_history = deque(valid_turns, maxlen=3)
        
        if not valid_turns:
            return ""
            
        history_text = "CONVERSACIÓN RECIENTE (TU MEMORIA):\n"
        for t in valid_turns:
            # Acortamos un poco la respuesta previa de la IA para ahorrar tokens
            resp_short = t['response'][:250] + "..." if len(t['response']) > 250 else t['response']
            history_text += f"> USUARIO: {t['query']}\n> TÚ DIJISTE: {resp_short}\n"
        return history_text + "\n"

# Almacén global de contextos (Volátil - RAM)
_user_contexts: Dict[str, UserAIContext] = {}

def get_user_context(user_id: str) -> UserAIContext:
    """Obtiene o crea el contexto de un usuario."""
    uid = str(user_id)
    if uid not in _user_contexts:
        _user_contexts[uid] = UserAIContext(uid)
    return _user_contexts[uid]

def register_ai_event(user_id: Optional[str], data: dict):
    """
    Punto de entrada global para registrar eventos técnicos.
    Seguridad: Si no hay user_id (ej. tareas de fondo), no se registra en contexto personal.
    """
    if not user_id or not isinstance(data, dict):
        return
    
    ctx = get_user_context(user_id)
    ctx.add_event(data)
