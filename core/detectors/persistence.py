import logging
import threading
from core import db

logger = logging.getLogger(__name__)

def process_ad_persistence(pair: str, snap):
    """
    Procesa la persistencia de anuncios individuales fuera del hilo principal.
    Optimizado para usar una sola conexión por lote.
    """
    import sqlite3
    from core.db import DB_PATH
    
    conn = None
    try:
        # Aumentamos timeout a 60s para una operación de lote pesada
        conn = sqlite3.connect(DB_PATH, timeout=60, isolation_level=None)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        # Aseguramos el bloqueo de escritura DESDE EL PRINCIPIO para evitar SQLITE_BUSY al "upgradear" el lock a mitad del bucle
        conn.execute("BEGIN IMMEDIATE")
        cur = conn.cursor()
        
        for i, ad in enumerate(snap.ads):
            if ad.ad_id == "N/A":
                continue
            
            # 1. Actualizar Ciclo de Vida (Lógica inlined para evitar múltiples aperturas en db.py)
            ts = snap.timestamp.isoformat()
            cur.execute("SELECT last_price, price_changes FROM ad_lifecycle WHERE ad_id = ?", (ad.ad_id,))
            row = cur.fetchone()
            
            if not row:
                cur.execute(
                    "INSERT INTO ad_lifecycle (ad_id, merchant_id, pair, side, first_seen, last_seen, price_changes, initial_price, last_price) VALUES (?,?,?,?,?,?,0,?,?)",
                    (ad.ad_id, ad.merchant_id, pair, ad.side, ts, ts, ad.price, ad.price)
                )
            else:
                last_p, changes = row[0], row[1]
                if abs(ad.price - last_p) > 0.0001:
                    changes += 1
                cur.execute(
                    "UPDATE ad_lifecycle SET last_seen = ?, price_changes = ?, last_price = ? WHERE ad_id = ?",
                    (ts, changes, ad.price, ad.ad_id)
                )
                
            # 2. Guardar Comportamiento Histórico (Top 20)
            if i < 20:
                cur.execute(
                    "INSERT INTO ad_behavior_history (ad_id, price, volume, position, timestamp) VALUES (?,?,?,?,?)",
                    (ad.ad_id, ad.price, ad.quantity, i + 1, ts)
                )
        
        conn.execute("COMMIT")
    except Exception as e:
        if conn:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
        logger.error(f"Error en persistencia de anuncios (batch): {e}")
    finally:
        if conn: conn.close()
