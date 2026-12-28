import sqlite3
import json
import secrets
from pathlib import Path
from datetime import datetime, timedelta, timezone
from typing import Optional
import logging


import threading
_local_db_state = threading.local()

def get_db_connection(timeout=30):
    conn = getattr(_local_db_state, 'conn', None)
    if conn is None:
        conn = sqlite3.connect(DB_PATH, timeout=timeout, isolation_level=None)
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA busy_timeout=5000")
        except Exception:
            pass
        _local_db_state.conn = conn
    return conn

BASE_DIR = Path(__file__).resolve().parent.parent
DB_PATH = BASE_DIR / "data" / "p2p_data.db"
logger = logging.getLogger(__name__)


def init_user_db():
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS bot_usage_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id TEXT NOT NULL,
            timestamp TEXT NOT NULL,
            command TEXT NOT NULL,
            result TEXT NOT NULL,
            response_time REAL,
            details TEXT
        )
        """
    )
    # Índices para búsquedas rápidas diarias
    cur.execute(
        "CREATE INDEX IF NOT EXISTS idx_usage_user_ts ON bot_usage_logs(user_id, timestamp)")

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS blacklist (
            user_id TEXT PRIMARY KEY,
            reason TEXT,
            timestamp TEXT
        )
        """
    )

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS daily_waitlist (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id TEXT NOT NULL,
            date TEXT NOT NULL,
            timestamp TEXT NOT NULL,
            status TEXT DEFAULT 'WAITING',
            promoted_at TEXT,
            UNIQUE(user_id, date)
        )
        """
    )

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS user_preferences (
            user_id TEXT PRIMARY KEY,
            currency TEXT DEFAULT 'COP',
            exchange TEXT DEFAULT 'binance',
            tier TEXT DEFAULT 'FREE',
            operational_cost_pct REAL DEFAULT 0.0,
            web_token TEXT
        )
        """
    )

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS scheduled_tasks (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id TEXT NOT NULL,
            command TEXT NOT NULL,
            options TEXT,
            interval_minutes INTEGER NOT NULL,
            last_run TEXT,
            created_at TEXT NOT NULL
        )
        """
    )
    cur.execute("CREATE INDEX IF NOT EXISTS idx_tasks_user ON scheduled_tasks(user_id)")

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS user_exceptions (
            user_id TEXT PRIMARY KEY,
            expiration TEXT NOT NULL,
            type TEXT DEFAULT 'PROMO',
            timestamp TEXT NOT NULL
        )
        """
    )

    # Bloque de Migraciones (Agregar columnas a tablas existentes)
    try:
        cur.execute("ALTER TABLE daily_waitlist ADD COLUMN promoted_at TEXT")
    except sqlite3.OperationalError:
        pass  # La columna ya existe

    try:
        cur.execute("ALTER TABLE user_preferences ADD COLUMN tier TEXT DEFAULT 'FREE'")
    except sqlite3.OperationalError:
        pass

    try:
        cur.execute("ALTER TABLE user_preferences ADD COLUMN operational_cost_pct REAL DEFAULT 0.0")
    except sqlite3.OperationalError:
        pass

    try:
        cur.execute("ALTER TABLE user_preferences ADD COLUMN web_token TEXT")
    except sqlite3.OperationalError:
        pass

    cur.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_user_preferences_web_token ON user_preferences(web_token)"
    )

    conn.commit()
    pass # conn.close()


def log_usage(user_id: str, command: str, result: str, response_time: float = 0.0, details: dict = None):
    conn = get_db_connection()
    cur = conn.cursor()
    ts = datetime.now(timezone.utc).isoformat()
    det_json = json.dumps(details, ensure_ascii=False) if details else None
    try:
        cur.execute(
            "INSERT INTO bot_usage_logs (user_id, timestamp, command, result, response_time, details) VALUES (?,?,?,?,?,?)",
            (str(user_id), ts, command, result, response_time, det_json)
        )
        conn.commit()
    except Exception as e:
        logger.error(f"Error guardando log de uso: {e}")
    finally:
        pass # conn.close()


def is_blacklisted(user_id: str) -> bool:
    conn = get_db_connection()
    cur = conn.cursor()
    try:
        cur.execute("SELECT 1 FROM blacklist WHERE user_id = ?",
                    (str(user_id),))
        return cur.fetchone() is not None
    finally:
        pass # conn.close()


def set_blacklist_status(user_id: str, ban: bool, reason: str = ""):
    conn = get_db_connection()
    cur = conn.cursor()
    try:
        if ban:
            ts = datetime.now(timezone.utc).isoformat()
            cur.execute("INSERT OR REPLACE INTO blacklist (user_id, reason, timestamp) VALUES (?,?,?)", (str(
                user_id), reason, ts))
        else:
            cur.execute("DELETE FROM blacklist WHERE user_id = ?",
                        (str(user_id),))
        conn.commit()
    finally:
        pass # conn.close()


def add_to_waitlist(user_id: str) -> int:
    """Añade a la waitlist de hoy si no está. Retorna la posición."""
    conn = get_db_connection()
    cur = conn.cursor()
    today = datetime.now(timezone.utc).isoformat()[:10]
    ts = datetime.now(timezone.utc).isoformat()
    try:
        # Avoid overriding status if already there, ignore or do nothing
        cur.execute("INSERT OR IGNORE INTO daily_waitlist (user_id, date, timestamp, status) VALUES (?,?,?,?)",
                    (str(user_id), today, ts, 'WAITING'))
        conn.commit()

        # Calculate position
        cur.execute("SELECT COUNT(*) FROM daily_waitlist WHERE date = ? AND status = 'WAITING' AND timestamp <= (SELECT timestamp FROM daily_waitlist WHERE user_id = ? AND date = ? LIMIT 1)",
                    (today, str(user_id), today))
        pos = cur.fetchone()[0]
        return pos
    except Exception as e:
        logger.error(f"Error add_to_waitlist: {e}")
        return -1
    finally:
        pass # conn.close()


def get_next_in_waitlist() -> str:
    """Obtiene el user_id del siguiente en waitlist o None. Lo marca como PROMOTED."""
    conn = get_db_connection()
    cur = conn.cursor()
    today = datetime.now(timezone.utc).isoformat()[:10]
    try:
        cur.execute(
            "SELECT user_id FROM daily_waitlist WHERE date = ? AND status = 'WAITING' ORDER BY timestamp ASC LIMIT 1", (today,))
        row = cur.fetchone()
        if row:
            uid = row[0]
            pts = datetime.now(timezone.utc).isoformat()
            cur.execute(
                "UPDATE daily_waitlist SET status = 'PROMOTED', promoted_at = ? WHERE user_id = ? AND date = ?", (pts, uid, today))
            conn.commit()
            return uid
        return None
    except Exception as e:
        logger.error(f"Error get_next_in_waitlist: {e}")
        return None
    finally:
        pass # conn.close()


def is_user_vip(user_id: str) -> bool:
    """Verifica si el usuario tiene una excepción activa (VIP)."""
    conn = get_db_connection()
    cur = conn.cursor()
    now = datetime.now(timezone.utc).isoformat()
    try:
        cur.execute("SELECT 1 FROM user_exceptions WHERE user_id = ? AND expiration > ?", (str(user_id), now))
        return cur.fetchone() is not None
    finally:
        pass # conn.close()


def set_user_exception(user_id: str, days: int = 0, exc_type: str = "PROMO"):
    """
    Agrega una excepción temporal al usuario. 
    Si days=0 se asume permanente (ej. Admin), pero se guarda como fecha lejana.
    """
    conn = get_db_connection()
    cur = conn.cursor()
    ts = datetime.now(timezone.utc).isoformat()
    # Si days es 0 o muy grande (admin), ponemos año 2099
    if days <= 0 or days > 3650:
        exp = datetime(2099, 12, 31).isoformat()
    else:
        exp = (datetime.now(timezone.utc) + timedelta(days=days)).isoformat()
        
    try:
        cur.execute(
            "INSERT OR REPLACE INTO user_exceptions (user_id, expiration, type, timestamp) VALUES (?,?,?,?)",
            (str(user_id), exp, exc_type, ts)
        )
        conn.commit()
    finally:
        pass # conn.close()


def check_daily_limits(user_id: str, max_users: int = 30, max_requests_per_user: int = 15) -> tuple[bool, str]:
    """
    Verifica si el user_id puede ejecutar un comando hoy.
    """
    if is_blacklisted(user_id):
        return False, "BANNED"
    
    # Bypass para VIPs/Admins
    if is_user_vip(user_id):
        return True, "VIP"
    
    conn = get_db_connection()
    cur = conn.cursor()
    today_prefix = datetime.now(timezone.utc).isoformat()[:10]

    try:
        cur.execute(
            "SELECT COUNT(*) FROM bot_usage_logs WHERE user_id = ? AND timestamp LIKE ? AND result NOT IN ('LIMIT_USER', 'CAPACITY_FULL', 'WAITLIST', 'BANNED', 'ALREADY_WAITLIST', 'WEB_OK')",
            (str(user_id), f"{today_prefix}%")
        )
        user_reqs = cur.fetchone()[0]

        # 1. Ya alcanzó sus consultas máximas
        if user_reqs >= max_requests_per_user:
            return False, "USER_LIMIT_REACHED"

        # 2. Tiene solicitudes válidas parciales >0 (Ocupa un Slot)
        if user_reqs > 0:
            return True, "OK"

        # 3. No tiene solicitudes. Revisar si fue promovido recientemente en waitlist.
        cur.execute("SELECT 1 FROM daily_waitlist WHERE user_id = ? AND date = ? AND status = 'PROMOTED'", (str(
            user_id), today_prefix))
        was_promoted = cur.fetchone() is not None
        if was_promoted:
            return True, "OK"

        # 4. Chequeo de Slots Activos Totales
        # Usuarios que están logueados SIN llegar al límite (ocupan slots)
        cur.execute('''
            SELECT user_id, COUNT(*) as reqs
            FROM bot_usage_logs
            WHERE timestamp LIKE ? AND result NOT IN ('LIMIT_USER', 'CAPACITY_FULL', 'WAITLIST', 'BANNED', 'ALREADY_WAITLIST', 'WEB_OK')
            GROUP BY user_id
        ''', (f"{today_prefix}%",))
        rows = cur.fetchall()

        users_in_logs = set(row[0] for row in rows)
        active_from_logs = sum(
            1 for row in rows if row[1] < max_requests_per_user)

        # Usuarios promovidos que aún no tiran su primer query valido
        cur.execute(
            "SELECT user_id FROM daily_waitlist WHERE date = ? AND status = 'PROMOTED'", (today_prefix,))
        promoted_users = set(row[0] for row in cur.fetchall())
        active_promoted_no_logs = len(promoted_users - users_in_logs)

        currently_active_slots = active_from_logs + active_promoted_no_logs

        if currently_active_slots >= max_users:
            cur.execute("SELECT status FROM daily_waitlist WHERE user_id = ? AND date = ?", (str(
                user_id), today_prefix))
            wl_status = cur.fetchone()
            if wl_status and wl_status[0] == 'WAITING':
                cur.execute("SELECT COUNT(*) FROM daily_waitlist WHERE date = ? AND status = 'WAITING' AND timestamp <= (SELECT timestamp FROM daily_waitlist WHERE user_id = ? AND date = ? LIMIT 1)",
                            (today_prefix, str(user_id), today_prefix))
                pos = cur.fetchone()[0]
                return False, f"ALREADY_WAITLIST_{pos}"

            pos = add_to_waitlist(user_id)
            return False, f"WAITLIST_{pos}"

        return True, "OK"
    except Exception as e:
        logger.error(f"Error verificando límites: {e}")
        return True, "ERROR_ALLOW"
    finally:
        pass # conn.close()


def check_command_limit(user_id: str, command: str, max_limit: int) -> bool:
    """
    Verifica si un usuario ha superado el límite de un comando específico hoy.
    Retorna True si puede proceder (está bajo el límite), False si lo alcanzó.
    """
    if is_user_vip(user_id):
        return True
    
    conn = get_db_connection()
    cur = conn.cursor()
    today_prefix = datetime.now(timezone.utc).isoformat()[:10]
    
    try:
        # Contamos solo SUCCESS o ejecuciones válidas
        cur.execute(
            "SELECT COUNT(*) FROM bot_usage_logs WHERE user_id = ? AND command = ? AND timestamp LIKE ? AND result = 'SUCCESS'",
            (str(user_id), command, f"{today_prefix}%")
        )
        count = cur.fetchone()[0]
        return count < max_limit
    except Exception as e:
        logger.error(f"Error en check_command_limit: {e}")
        return True # Fallback seguro
    finally:
        pass

def get_user_currency(user_id: str) -> str:
    """Retorna la moneda preferida del usuario, default 'COP'."""
    conn = get_db_connection()
    cur = conn.cursor()
    try:
        cur.execute(
            "SELECT currency FROM user_preferences WHERE user_id = ?", (str(user_id),))
        row = cur.fetchone()
        return row[0] if row else "COP"
    finally:
        pass # conn.close()


def set_user_currency(user_id: str, currency: str):
    """Establece la moneda preferida del usuario."""
    conn = get_db_connection()
    cur = conn.cursor()
    try:
        cur.execute(
            "INSERT OR REPLACE INTO user_preferences (user_id, currency, exchange) VALUES (?, ?, (SELECT exchange FROM user_preferences WHERE user_id = ?))", 
            (str(user_id), currency.upper(), str(user_id))
        )
        if cur.rowcount == 0: # Si no existe, insertar con defaults
             cur.execute("INSERT INTO user_preferences (user_id, currency) VALUES (?, ?)", (str(user_id), currency.upper()))
        conn.commit()
    finally:
        pass # conn.close()

def get_user_exchange(user_id: str) -> str:
    """Retorna el exchange preferido del usuario, default 'binance'."""
    conn = get_db_connection()
    cur = conn.cursor()
    try:
        cur.execute("SELECT exchange FROM user_preferences WHERE user_id = ?", (str(user_id),))
        row = cur.fetchone()
        return row[0] if row and row[0] else "binance"
    finally:
        pass # conn.close()

def set_user_exchange(user_id: str, exchange: str):
    """Establece el exchange preferido del usuario."""
    conn = get_db_connection()
    cur = conn.cursor()
    try:
        cur.execute(
            "INSERT INTO user_preferences (user_id, exchange) VALUES (?, ?) "
            "ON CONFLICT(user_id) DO UPDATE SET exchange=excluded.exchange",
            (str(user_id), exchange.lower())
        )
        conn.commit()
    finally:
        pass # conn.close()

def get_user_tier(user_id: str) -> str:
    """Retorna el tier del usuario (FREE, PRO, WHALE, ADMIN)."""
    conn = get_db_connection()
    cur = conn.cursor()
    try:
        cur.execute("SELECT tier FROM user_preferences WHERE user_id = ?", (str(user_id),))
        row = cur.fetchone()
        return row[0] if row and row[0] else "FREE"
    finally:
        pass # conn.close()

def set_user_tier(user_id: str, tier: str):
    """Establece el tier del usuario."""
    conn = get_db_connection()
    cur = conn.cursor()
    ts = datetime.now(timezone.utc).isoformat()
    try:
        cur.execute(
            "INSERT INTO user_preferences (user_id, tier) VALUES (?, ?) "
            "ON CONFLICT(user_id) DO UPDATE SET tier=excluded.tier",
            (str(user_id), tier.upper())
        )
        conn.commit()
    finally:
        pass # conn.close()

def get_user_operational_cost(user_id: str) -> float:
    """Retorna el costo operativo (%) del usuario, default 0.0."""
    conn = get_db_connection()
    cur = conn.cursor()
    try:
        cur.execute("SELECT operational_cost_pct FROM user_preferences WHERE user_id = ?", (str(user_id),))
        row = cur.fetchone()
        return row[0] if row and row[0] is not None else 0.0
    finally:
        pass # conn.close()

def set_user_operational_cost(user_id: str, cost: float):
    """Establece el costo operativo (%) del usuario."""
    conn = get_db_connection()
    cur = conn.cursor()
    try:
        cur.execute(
            "INSERT INTO user_preferences (user_id, operational_cost_pct) VALUES (?, ?) "
            "ON CONFLICT(user_id) DO UPDATE SET operational_cost_pct=excluded.operational_cost_pct",
            (str(user_id), float(cost))
        )
        conn.commit()
    finally:
        pass # conn.close()


# --- Tokens Web Personales (Dashboard Beta) ---

def _new_web_token() -> str:
    """Genera un token URL-safe de alta entropía para acceso al dashboard web."""
    return f"fm_{secrets.token_urlsafe(24)}"


def get_web_token(user_id: str) -> Optional[str]:
    """Retorna el web_token actual de un telegram_id o None si aún no tiene."""
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute(
        "SELECT web_token FROM user_preferences WHERE user_id = ?",
        (str(user_id),),
    )
    row = cur.fetchone()
    if row and row[0]:
        return str(row[0])
    return None


def rotate_web_token(user_id: str) -> str:
    """Genera y guarda un nuevo web_token único para el telegram_id (invalida el anterior)."""
    conn = get_db_connection()
    cur = conn.cursor()
    uid = str(user_id)
    for _ in range(5):
        token = _new_web_token()
        try:
            cur.execute(
                "INSERT INTO user_preferences (user_id, web_token) VALUES (?, ?) "
                "ON CONFLICT(user_id) DO UPDATE SET web_token=excluded.web_token",
                (uid, token),
            )
            conn.commit()
            return token
        except sqlite3.IntegrityError:
            continue
    raise RuntimeError("No se pudo generar un web_token único tras múltiples intentos.")


def get_or_create_web_token(user_id: str) -> str:
    """Retorna el web_token existente del usuario o genera uno nuevo si no tiene."""
    existing = get_web_token(user_id)
    if existing:
        return existing
    return rotate_web_token(user_id)


def validate_web_token(token: str) -> Optional[str]:
    """
    Valida un web_token y retorna el telegram_id (str) asociado si es válido
    y el usuario no está en blacklist. Retorna None si es inválido.
    """
    cleaned = (token or "").strip()
    if not cleaned:
        return None
    conn = get_db_connection()
    cur = conn.cursor()
    try:
        cur.execute(
            "SELECT user_id FROM user_preferences WHERE web_token = ?",
            (cleaned,),
        )
        row = cur.fetchone()
        if not row or not row[0]:
            return None
        uid = str(row[0])
        if is_blacklisted(uid):
            return None
        return uid
    except sqlite3.OperationalError:
        return None

# --- Automatizaciones (Scheduled Tasks) ---

def add_scheduled_task(user_id: str, command: str, options: str, interval: int) -> int:
    """Guarda una nueva tarea programada. Si ya existe una igual para ese usuario, la actualiza (prevención de clones)."""
    conn = get_db_connection()
    cur = conn.cursor()
    ts = datetime.now(timezone.utc).isoformat()
    try:
        # Prevención de duplicación: Buscar tarea similar activa
        cur.execute(
            "SELECT id FROM scheduled_tasks WHERE user_id = ? AND command = ? AND options = ?",
            (str(user_id), command.lower(), options)
        )
        existing = cur.fetchone()
        
        if existing:
            # Actualizar intervalo y resetear last_run
            task_id = existing[0]
            cur.execute(
                "UPDATE scheduled_tasks SET interval_minutes = ?, created_at = ?, last_run = NULL WHERE id = ?",
                (interval, ts, task_id)
            )
            conn.commit()
            logger.info(f"🔄 Tarea {task_id} actualizada para {user_id} (Deduplicación activa).")
            return task_id
        else:
            # Insertar nueva
            cur.execute(
                "INSERT INTO scheduled_tasks (user_id, command, options, interval_minutes, created_at) VALUES (?,?,?,?,?)",
                (str(user_id), command.lower(), options, interval, ts)
            )
            last_id = cur.lastrowid
            conn.commit()
            return last_id
    finally:
        pass # conn.close()

def get_user_tasks(user_id: str):
    """Retorna lista de tareas de un usuario."""
    conn = get_db_connection()
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()
    try:
        cur.execute("SELECT * FROM scheduled_tasks WHERE user_id = ?", (str(user_id),))
        return [dict(r) for r in cur.fetchall()]
    finally:
        pass # conn.close()

def delete_task(task_id: int, user_id: str = None) -> bool:
    """Borra una tarea. Si se pasa user_id, se verifica propiedad."""
    conn = get_db_connection()
    cur = conn.cursor()
    try:
        if user_id:
            cur.execute("DELETE FROM scheduled_tasks WHERE id = ? AND user_id = ?", (task_id, str(user_id)))
        else:
            cur.execute("DELETE FROM scheduled_tasks WHERE id = ?", (task_id,))
        success = cur.rowcount > 0
        conn.commit()
        return success
    finally:
        pass # conn.close()

def get_all_active_tasks():
    """Retorna todas las tareas para re-agendar al reiniciar."""
    conn = get_db_connection()
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()
    try:
        cur.execute("SELECT * FROM scheduled_tasks")
        return [dict(r) for r in cur.fetchall()]
    finally:
        pass # conn.close()

def update_task_last_run(task_id: int):
    """Actualiza timestamp de última ejecución."""
    conn = get_db_connection()
    cur = conn.cursor()
    ts = datetime.now(timezone.utc).isoformat()
    try:
        cur.execute("UPDATE scheduled_tasks SET last_run = ? WHERE id = ?", (ts, task_id))
        conn.commit()
    finally:
        pass # conn.close()
