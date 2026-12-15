import argparse
import logging
from core.db import init_db, init_merchant_stats_table, prune_old_records
from core.user_db import get_db_connection as get_user_db_connection, init_user_db

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger(__name__)


def check_migrations():
    """Realiza verificaciones de integridad y migraciones pendientes."""
    logger.info("Verificando integridad de base de datos...")

    # Asegurar que las tablas base existen
    init_db()
    init_user_db()
    init_merchant_stats_table()

    # Migración: Verificar columna 'tier' en user_preferences
    conn = get_user_db_connection()
    cur = conn.cursor()
    try:
        cur.execute("PRAGMA table_info(user_preferences)")
        columns = [column[1] for column in cur.fetchall()]
        if "tier" not in columns:
            logger.info("Migración: Añadiendo columna 'tier' a user_preferences...")
            cur.execute("ALTER TABLE user_preferences ADD COLUMN tier TEXT DEFAULT 'FREE'")
            logger.info("Columna 'tier' añadida exitosamente.")
        else:
            logger.debug("Columna 'tier' ya existe.")
    except Exception as e:
        logger.error(f"Error en migración de 'tier': {e}")
    finally:
        cur.close()

    logger.info("Base de datos lista para operar.")


def main():
    parser = argparse.ArgumentParser(description="Mantenimiento e integridad de p2p_data.db.")
    parser.add_argument(
        "--prune-days",
        type=int,
        default=None,
        help="Si se indica, purga registros históricos mayores a N días y compacta con VACUUM.",
    )
    parser.add_argument(
        "--no-vacuum",
        action="store_true",
        help="Omitir VACUUM tras la poda (útil si el disco temporal está muy ajustado).",
    )
    args = parser.parse_args()

    check_migrations()

    if args.prune_days is not None:
        logger.info("Iniciando poda de registros históricos > %d días (vacuum=%s)...", args.prune_days, not args.no_vacuum)
        summary = prune_old_records(days=args.prune_days, run_vacuum=not args.no_vacuum)
        logger.info(
            "Poda finalizada | total_eliminados=%d | vacuum=%s | detalle=%s",
            summary["total_deleted"],
            summary["vacuum"],
            summary["deleted"],
        )


if __name__ == "__main__":
    main()
