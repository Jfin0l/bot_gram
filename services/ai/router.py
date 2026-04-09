import logging
from typing import Optional, Tuple

logger = logging.getLogger(__name__)

# Definición de patrones básicos que no necesitan IA (Cache RAM)
DIRECT_KEYWORDS = [
    "spread", 
    "precio", 
    "volumen", 
    "mercado", 
    "volatilidad", 
    "tasa", 
    "muro", 
    "profundidad"
]

def analyze_intent(text: str) -> Tuple[str, bool]:
    """
    Analiza la intención del usuario. 
    Retorna (Intento, es_complejo).
    - es_complejo=True: Requiere Gemini.
    - es_complejo=False: Se puede resolver con los handlers de RAM existentes.
    """
    query = text.lower().strip()
    
    # Intenciones complejas (Análisis, Estrategia, Simulación)
    complex_triggers = ["es buen momento", "recomienda", "análisis", "estrategia", "si mi costo", "analiza"]
    if any(trigger in query for trigger in complex_triggers):
        return "complex_analysis", True
        
    # Fase 3: RAG Histórico (Si hablan de periodos temporales pasados o recientes)
    historical_triggers = ["ayer", "seman", "pasad", "anoche", "histori", "hora", "dia", "tendencia"]
    if any(trigger in query for trigger in historical_triggers):
        return "historical_rag", True
    
    # Comprobación de palabras clave directas
    # Si la pregunta es solo una palabra clave o contiene una, pero no tiene verbos de análisis
    if any(kw in query for kw in DIRECT_KEYWORDS):
        # Si la pregunta es muy corta, asumimos consulta directa a RAM
        if len(query.split()) < 4:
            return "direct_ram", False
    
    # Si no encaja en lo anterior pero parece una pregunta general, enviamos a IA
    if "?" in query or len(query.split()) > 5:
        return "general_query", True
        
    return "unknown", True # Por defecto, mejor IA que nada
