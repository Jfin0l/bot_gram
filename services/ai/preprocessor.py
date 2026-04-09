import re
import logging

logger = logging.getLogger(__name__)

class AIPreprocessor:
    @staticmethod
    def parse(query_text: str, default_cost: float) -> tuple[str, float]:
        """
        Limpia la solicitud del usuario y extrae configuraciones inyectadas.
        Ej: "Cual es el mpi si mi costo es 0.5%" -> extrae 0.5 como costo.
        """
        cost = default_cost
        query_clean = query_text.strip()
        
        cost_match = re.search(r"costo(?: es | del |: )?([0-9.]+)", query_clean.lower())
        if cost_match:
            try:
                cost = float(cost_match.group(1))
                logger.info(f"AI Preprocessor: Overriding user cost to {cost}%")
            except ValueError:
                pass
                
        return query_clean, cost
