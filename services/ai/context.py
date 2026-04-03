import json
import logging
from collections import deque
from datetime import datetime, timezone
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
