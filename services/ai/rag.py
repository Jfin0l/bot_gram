import datetime
import logging
from core.db import get_db_connection

logger = logging.getLogger(__name__)

class HistoricalRAG:
    """
    Motor Ligero de Búsqueda Temporal (Retro-Alimentación RAG)
    Se alimenta de la tabla spread_analysis y ad_lifecycle de p2p_data.db
    Extrae la información pertinente de las últimas 24-48h de forma token-friendly.
    """
    
    @staticmethod
    def fetch_historical_context(hours: int = 48) -> str:
        """
        Extrae y pre-procesa el vector temporal para inyectar en Gemini.
        """
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            
            # Timestamp Límite
            limit_time = (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(hours=hours)).isoformat()
            
            # Intentamos traer la tabla persistente de spreads (asumiendo que se guardan los consolidados)
            cur.execute(
                "SELECT timestamp, pair, avg_cost, avg_revenue, spread_pct "
                "FROM spread_analysis "
                "ORDER BY timestamp DESC LIMIT ?",
                (hours,)
            )
            rows = cur.fetchall()
            
            if not rows:
                return ""
            
            # Como vienen en orden descendente, los invertimos para orden cronológico
            rows.reverse()
                
            # Formato de RAG ultraligero
            text = "📊 [BASE DE DATOS] CONTEXTO HISTÓRICO RAG (Últimas 48h):\n"
            text += "Hora UTC | Par | Costo Avg | Venta Avg | Spread %\n"
            
            # Imprimimos de a salto de 2 para no estresar el token count (1 registro c/ 2 horas aprox si hay data masiva)
            step = max(1, len(rows) // 24)
            for i in range(0, len(rows), step):
                r = rows[i]
                # Recortamos la fecha de '2026-04-09T03:00' a '04-09 03:00'
                ts = r[0][5:16].replace("T", " ")
                text += f"{ts} | {r[1]} | {r[2]:.2f} | {r[3]:.2f} | {r[4]:.2f}%\n"
                
            text += "\n"
            return text
            
        except Exception as e:
            logger.error(f"Error extrayendo RAG histórico: {e}")
            return ""
