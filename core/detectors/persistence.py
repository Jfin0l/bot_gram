import logging
import threading
from core import db

logger = logging.getLogger(__name__)

def process_ad_persistence(pair: str, snap):
    """
    Procesa la persistencia de anuncios individuales fuera del hilo principal.
    """
    try:
        for i, ad in enumerate(snap.ads):
            if ad.ad_id == "N/A":
                continue
            
            # 1. Actualizar Ciclo de Vida
            db.update_ad_lifecycle(
                ad_id=ad.ad_id,
                merchant_id=ad.merchant_id,
                pair=pair,
                side=ad.side,
                price=ad.price
            )
            
            # 2. Guardar Comportamiento Histórico (Snapshot del Ad)
            # Limitamos el guardado de comportamiento a los primeros 20 para no saturar la DB
            # en cada snapshot de 100+ ads, pero el lifecycle se actualiza para todos.
            if i < 20:
                db.save_ad_behavior(
                    ad_id=ad.ad_id,
                    price=ad.price,
                    volume=ad.quantity,
                    position=i + 1
                )
    except Exception as e:
        logger.error(f"Error en persistencia de anuncios: {e}")
