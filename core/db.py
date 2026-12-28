import os
import sqlite3
import json
from pathlib import Path
from datetime import datetime, timezone, timedelta


import threading
_local_db_state = threading.local()

def get_db_connection(timeout=30):
    db_path_str = os.fspath(DB_PATH)
    conn = getattr(_local_db_state, 'conn', None)
    cached_path = getattr(_local_db_state, 'db_path', None)
    if conn is None or cached_path != db_path_str:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        parent_dir = os.path.dirname(db_path_str)
        if parent_dir:
            os.makedirs(parent_dir, exist_ok=True)
        conn = sqlite3.connect(db_path_str, timeout=timeout, isolation_level=None)
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            # Usar el timeout pasado (por defecto 30s) convertido a ms
            conn.execute(f"PRAGMA busy_timeout={timeout * 1000}")
        except Exception:
            pass
        _local_db_state.conn = conn
        _local_db_state.db_path = db_path_str
    return conn

# Ruta absoluta basada en la raíz del proyecto para evitar duplicidad de DBs por CWD
BASE_DIR = Path(__file__).resolve().parent.parent
DB_PATH = BASE_DIR / "data" / "p2p_data.db"


def _ensure_db():
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute("PRAGMA journal_mode=WAL")
    cur.execute("PRAGMA synchronous=NORMAL")
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS raw_responses (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp_utc TEXT NOT NULL,
            exchange TEXT NOT NULL,
            fiat TEXT NOT NULL,
            trade_type TEXT NOT NULL,
            raw_json TEXT NOT NULL
        )
        """
    )
    conn.commit()
    pass # conn.close()

    # snapshots table
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS snapshots (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp_utc TEXT NOT NULL,
            pair TEXT NOT NULL,
            rows_fetched INTEGER,
            avg_price_simple REAL,
            avg_price_weighted REAL,
            spread_pct REAL,
            coef_var REAL,
            total_exposed_volume REAL,
            top1_price REAL,
            top1_vol REAL,
            top1_nick TEXT,
            top3_prices TEXT,
            arb_estimate_cop_to_ves_pct REAL,
            arb_estimate_ves_to_cop_pct REAL,
            raw_json TEXT
        )
        """
    )
    conn.commit()
    pass # conn.close()

    # Indexes to speed common queries
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute(
        "CREATE INDEX IF NOT EXISTS idx_snapshots_pair ON snapshots(pair)")
    cur.execute(
        "CREATE INDEX IF NOT EXISTS idx_snapshots_ts ON snapshots(timestamp_utc)")
    # aggregated prices table (10-minute buckets)
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS aggregated_prices (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            pair TEXT NOT NULL,
            bucket_start TEXT NOT NULL,
            avg_price REAL,
            min_price REAL,
            max_price REAL,
            volume REAL,
            spread_pct REAL,
            volatility REAL,
            sample_count INTEGER
        )
        """
    )
    cur.execute(
        "CREATE INDEX IF NOT EXISTS idx_agg_pair_bucket ON aggregated_prices(pair, bucket_start)")
    # events table (simple signals/anomalies)
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_type TEXT NOT NULL,
            pair TEXT,
            timestamp TEXT NOT NULL,
            severity INTEGER,
            details TEXT
        )
        """
    )
    cur.execute("CREATE INDEX IF NOT EXISTS idx_events_ts ON events(timestamp)")

    # Tabla de métricas históricas (para /spread dia, /volume, /depth)
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS market_metrics_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            pair TEXT NOT NULL,
            metric_name TEXT NOT NULL,
            value REAL NOT NULL,
            timestamp TEXT NOT NULL,
            details TEXT
        )
        """
    )
    cur.execute(
        "CREATE INDEX IF NOT EXISTS idx_metrics_name_ts ON market_metrics_history(metric_name, timestamp)")
    cur.execute(
        "CREATE INDEX IF NOT EXISTS idx_metrics_pair ON market_metrics_history(pair)")

    # Tabla para persistencia de /spread (Mapa de calor y análisis histórico)
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS spread_analysis (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            pair TEXT NOT NULL,
            timestamp TEXT NOT NULL,
            avg_cost REAL,
            avg_revenue REAL,
            spread_pct REAL,
            details TEXT
        )
        """
    )
    cur.execute("CREATE INDEX IF NOT EXISTS idx_spread_ts ON spread_analysis(timestamp)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_spread_pair ON spread_analysis(pair)")

    # Tabla para registro de donaciones / pagos (TTPay)
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS donations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id TEXT NOT NULL,
            amount REAL NOT NULL,
            currency TEXT DEFAULT 'USDT',
            status TEXT DEFAULT 'PENDING',
            out_trade_no TEXT UNIQUE NOT NULL,
            transaction_id TEXT,
            timestamp TEXT NOT NULL
        )
        """
    )
    cur.execute("CREATE INDEX IF NOT EXISTS idx_donations_user ON donations(user_id)")

    # Tabla para historial de anuncios de comerciantes (Top 50)
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS merchant_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            merchant_id TEXT NOT NULL,
            merchant_name TEXT,
            pair TEXT NOT NULL,
            side TEXT NOT NULL,
            price REAL NOT NULL,
            position INTEGER,
            volume REAL,
            timestamp TEXT NOT NULL
        )
        """
    )
    cur.execute("CREATE INDEX IF NOT EXISTS idx_merchant_id ON merchant_history(merchant_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_merchant_ts ON merchant_history(timestamp)")

    # Tabla para perfiles persistentes y scores de automatización
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS merchant_registry (
            merchant_id TEXT PRIMARY KEY,
            nickname TEXT,
            automation_score REAL DEFAULT 0,
            classification TEXT DEFAULT 'HUMANO',
            last_seen TEXT,
            details TEXT
        )
        """
    )
    
    # Tabla legacy/analytics para promedios por hora necesarios en /merchant
    cur.execute("""
        CREATE TABLE IF NOT EXISTS merchant_stats (
            merchant TEXT,
            pair TEXT,
            side TEXT,
            volume_usdt REAL,
            avg_price REAL,
            ad_count INTEGER,
            hour INTEGER,
            date TEXT,
            UNIQUE(merchant, pair, side, date, hour)
        )
    """)

    # v3.0 Intelligence Layer: Ad Lifecycle Table
    cur.execute("""
        CREATE TABLE IF NOT EXISTS ad_lifecycle (
            ad_id TEXT PRIMARY KEY,
            merchant_id TEXT,
            pair TEXT,
            side TEXT,
            first_seen TEXT,
            last_seen TEXT,
            price_changes INTEGER DEFAULT 0,
            initial_price REAL,
            last_price REAL
        )
    """)

    # v3.0 Intelligence Layer: Ad Behavior History
    cur.execute("""
        CREATE TABLE IF NOT EXISTS ad_behavior_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ad_id TEXT,
            price REAL,
            volume REAL,
            position INTEGER,
            timestamp TEXT,
            FOREIGN KEY(ad_id) REFERENCES ad_lifecycle(ad_id)
        )
    """)
    cur.execute("CREATE INDEX IF NOT EXISTS idx_ad_bh_id ON ad_behavior_history(ad_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_ad_bh_ts ON ad_behavior_history(timestamp)")

    conn.commit()
    pass # conn.close()


def init_db():
    pass

def save_snapshot_summary(pair: str, summary: dict):
    """Guarda un snapshot resumido en la tabla `snapshots`.

    `summary` se espera que contenga claves compatibles con el antiguo CSV.
    """
    conn = get_db_connection()
    cur = conn.cursor()
    ts = summary.get("timestamp_utc") or datetime.now(timezone.utc).isoformat()
    raw = None
    cur.execute(
        """
        INSERT INTO snapshots (
            timestamp_utc, pair, rows_fetched, avg_price_simple,
            avg_price_weighted, spread_pct, coef_var, total_exposed_volume,
            top1_price, top1_vol, top1_nick, top3_prices,
            arb_estimate_cop_to_ves_pct, arb_estimate_ves_to_cop_pct, raw_json
        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """,
        (
            ts,
            summary.get("pair"),
            summary.get("rows_fetched"),
            summary.get("avg_price_simple"),
            summary.get("avg_price_weighted"),
            summary.get("spread_pct"),
            summary.get("coef_var"),
            summary.get("total_exposed_volume"),
            summary.get("top1_price"),
            summary.get("top1_vol"),
            summary.get("top1_nick"),
            summary.get("top3_prices"),
            summary.get("arb_estimate_cop_to_ves_pct"),
            summary.get("arb_estimate_ves_to_cop_pct"),
            raw,
        ),
    )
    conn.commit()
    pass # conn.close()


def init_merchant_stats_table():
    conn = get_db_connection()
    c = conn.cursor()
    c.execute("""
        CREATE TABLE IF NOT EXISTS merchant_stats (
            merchant TEXT,
            pair TEXT,
            side TEXT,
            volume_usdt REAL,
            avg_price REAL,
            ad_count INTEGER,
            hour INTEGER,
            date TEXT,
            UNIQUE(merchant, pair, side, date, hour)
        )
    """)
    conn.commit()
    pass # conn.close()


def fetch_latest_snapshots(limit: int = 10):
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute(
        "SELECT timestamp_utc, pair, raw_json FROM snapshots ORDER BY id DESC LIMIT ?", (limit,))
    rows = cur.fetchall()
    pass # conn.close()
    results = []
    for ts, pair, raw in rows:
        try:
            parsed = json.loads(raw)
        except Exception:
            parsed = raw
        results.append({"timestamp_utc": ts, "pair": pair, "raw": parsed})
    return results


def save_aggregated_price(pair: str, bucket_start: str, avg_price: float = None, min_price: float = None,
                          max_price: float = None, volume: float = None, spread_pct: float = None,
                          volatility: float = None, sample_count: int = None):
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO aggregated_prices (pair, bucket_start, avg_price, min_price, max_price, volume, spread_pct, volatility, sample_count) VALUES (?,?,?,?,?,?,?,?,?)",
        (pair, bucket_start, avg_price, min_price, max_price,
         volume, spread_pct, volatility, sample_count),
    )
    conn.commit()
    pass # conn.close()


def fetch_recent_aggregates(pair: str, limit: int = 50):
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute("SELECT bucket_start, avg_price, min_price, max_price, volume, spread_pct, volatility, sample_count FROM aggregated_prices WHERE pair = ? ORDER BY id DESC LIMIT ?", (pair, limit))
    rows = cur.fetchall()
    pass # conn.close()
    out = []
    for row in rows:
        out.append({
            'bucket_start': row[0],
            'avg_price': row[1],
            'min_price': row[2],
            'max_price': row[3],
            'volume': row[4],
            'spread_pct': row[5],
            'volatility': row[6],
            'sample_count': row[7],
        })
    return out


def save_event(event_type: str, pair: str, timestamp: str, details: dict = None, severity: int = 1):
    conn = get_db_connection()
    cur = conn.cursor()
    payload = json.dumps(details or {}, ensure_ascii=False)
    cur.execute("INSERT INTO events (event_type, pair, timestamp, severity, details) VALUES (?,?,?,?,?)",
                (event_type, pair, timestamp, severity, payload))
    conn.commit()
    pass # conn.close()


def recent_event_exists(event_type: str, pair: str, within_seconds: int = 300, match_details: dict = None) -> bool:
    """Return True if a recent event of same type/pair exists within `within_seconds`.

    If `match_details` is provided, the function will compare the stored event `details`
    JSON and require that all keys in `match_details` match exactly.
    """
    import datetime

    conn = get_db_connection()
    cur = conn.cursor()
    # fetch recent events of this type/pair (limit to reasonable number)
    cur.execute("SELECT timestamp, details FROM events WHERE event_type = ? AND pair = ? ORDER BY id DESC LIMIT 200", (event_type, pair))
    rows = cur.fetchall()
    pass # conn.close()

    now = datetime.datetime.now(datetime.timezone.utc)
    for ts_str, details_json in rows:
        try:
            ts = datetime.datetime.fromisoformat(ts_str)
        except Exception:
            # fallback: skip unparsable timestamps
            continue
        delta = (now - ts).total_seconds()
        if delta <= within_seconds:
            if match_details:
                try:
                    parsed = json.loads(details_json or "{}")
                except Exception:
                    parsed = {}
                ok = True
                for k, v in match_details.items():
                    if parsed.get(k) != v:
                        ok = False
                        break
                if ok:
                    return True
                else:
                    continue
            else:
                return True
    return False


def save_event_dedup(event_type: str, pair: str, timestamp: str, details: dict = None, severity: int = 1, dedup_seconds: int = 300, match_details: dict = None):
    """Save event only if a similar recent event does not exist.

    `match_details` is forwarded to `recent_event_exists` to compare specific fields (e.g., merchant).
    """
    if recent_event_exists(event_type, pair, within_seconds=dedup_seconds, match_details=match_details):
        return False
    save_event(event_type, pair, timestamp, details=details, severity=severity)
    return True


def get_latest_snapshot_for_pair(pair: str):
    """Devuelve la última snapshot almacenada para `pair` (por ejemplo 'USDT-COP')."""
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute(
        "SELECT timestamp_utc, raw_json FROM snapshots WHERE pair = ? ORDER BY id DESC LIMIT 1", (pair,))
    row = cur.fetchone()
    pass # conn.close()
    if not row:
        return None
    ts, raw = row
    try:
        parsed = json.loads(raw)
    except Exception:
        parsed = raw
    return {"timestamp_utc": ts, "pair": pair, "raw": parsed}


def query_snapshots(pair: str = None, since: str = None, limit: int = 100):
    """Consulta snapshots con filtros simples.

    - `pair`: filtra por par (ej. 'USDT-COP')
    - `since`: fecha ISO (incluye desde esa fecha)
    - `limit`: número máximo de resultados
    """
    conn = get_db_connection()
    cur = conn.cursor()
    q = "SELECT timestamp_utc, pair, raw_json FROM snapshots"
    conds = []
    params = []
    if pair:
        conds.append("pair = ?")
        params.append(pair)
    if since:
        conds.append("timestamp_utc >= ?")
        params.append(since)
    if conds:
        q += " WHERE " + " AND ".join(conds)
    q += " ORDER BY id DESC LIMIT ?"
    params.append(limit)
    cur.execute(q, params)
    rows = cur.fetchall()
    pass # conn.close()
    out = []
    for ts, p, raw in rows:
        try:
            parsed = json.loads(raw)
        except Exception:
            parsed = raw
        out.append({"timestamp_utc": ts, "pair": p, "raw": parsed})
    return out



def save_market_metric(pair: str, metric_name: str, value: float, details: dict = None):
    """Guarda una métrica de mercado histórica."""
    conn = get_db_connection()
    cur = conn.cursor()
    ts = datetime.now(timezone.utc).isoformat()
    det_json = json.dumps(details, ensure_ascii=False) if details else None
    cur.execute(
        "INSERT INTO market_metrics_history (pair, metric_name, value, timestamp, details) VALUES (?,?,?,?,?)",
        (pair, metric_name, value, ts, det_json)
    )
    conn.commit()
    pass # conn.close()


def fetch_metrics_history(pair: str, metric_name: str, since_hours: int = 24):
    """Obtiene el historial de una métrica específica."""
    conn = get_db_connection()
    cur = conn.cursor()
    cutoff = datetime.now(timezone.utc).replace(microsecond=0)
    import datetime as dt_mod
    cutoff = (cutoff - dt_mod.timedelta(hours=since_hours)).isoformat()

    cur.execute(
        "SELECT timestamp, value, details FROM market_metrics_history WHERE pair = ? AND metric_name = ? AND timestamp >= ? ORDER BY timestamp ASC",
        (pair, metric_name, cutoff)
    )
    rows = cur.fetchall()
    pass # conn.close()
    return [{"timestamp": r[0], "value": r[1], "details": json.loads(r[2]) if r[2] else None} for r in rows]


def save_spread_entry(pair: str, cost: float, revenue: float, spread: float, details: dict = None):
    """Guarda una entrada en el historial de spread para persistencia a largo plazo."""
    conn = get_db_connection()
    cur = conn.cursor()
    ts = datetime.now(timezone.utc).isoformat()
    det_json = json.dumps(details, ensure_ascii=False) if details else None
    cur.execute(
        "INSERT INTO spread_analysis (pair, timestamp, avg_cost, avg_revenue, spread_pct, details) VALUES (?,?,?,?,?,?)",
        (pair, ts, cost, revenue, spread, det_json)
    )
    conn.commit()
    pass # conn.close()


def prune_old_records(days: int = 15, run_vacuum: bool = True) -> dict:
    """Elimina registros históricos de alto volumen mayores a `days` días.

    Conserva intactas las tablas de usuarios, configuraciones, alertas `/auto`
    (`user_preferences`, `scheduled_tasks`, `blacklist`, `daily_waitlist`, `donations`)
    y estadísticas agregadas (`aggregated_prices`, `merchant_stats`, `merchant_registry`).
    """
    if days < 1:
        raise ValueError("`days` debe ser un entero >= 1")

    conn = get_db_connection()
    cur = conn.cursor()
    cutoff = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()

    # Solo tablas históricas/volátiles de alto volumen (tabla -> columna de timestamp)
    prunable_tables = [
        ("raw_responses", "timestamp_utc"),
        ("snapshots", "timestamp_utc"),
        ("ad_behavior_history", "timestamp"),
        ("ad_lifecycle", "last_seen"),
        ("merchant_history", "timestamp"),
        ("events", "timestamp"),
        ("market_metrics_history", "timestamp"),
        ("spread_analysis", "timestamp"),
        ("bot_usage_logs", "timestamp"),
    ]

    deleted_counts = {}
    vacuum_status = "skipped"
    wal_checkpoint = None

    try:
        cur.execute("SELECT name FROM sqlite_master WHERE type='table'")
        existing_tables = {row[0] for row in cur.fetchall()}

        for table, ts_col in prunable_tables:
            if table not in existing_tables:
                continue
            cur.execute(f"DELETE FROM {table} WHERE {ts_col} < ?", (cutoff,))
            deleted_counts[table] = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0

        # Siempre truncar el WAL tras la poda para evitar crecimiento descontrolado en VPS
        try:
            cur.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            wal_checkpoint = cur.fetchone()
        except Exception:
            wal_checkpoint = None

        if run_vacuum:
            try:
                cur.execute("PRAGMA auto_vacuum")
                av_row = cur.fetchone()
                av_mode = av_row[0] if av_row else 0
                if av_mode == 2:
                    cur.execute("PRAGMA incremental_vacuum")
                    vacuum_status = "incremental_vacuum"
                else:
                    cur.execute("VACUUM")
                    vacuum_status = "vacuum"
            except Exception as vac_err:
                vacuum_status = f"error: {vac_err}"
    finally:
        cur.close()

    return {
        "days": days,
        "cutoff": cutoff,
        "deleted": deleted_counts,
        "total_deleted": sum(deleted_counts.values()),
        "wal_checkpoint": wal_checkpoint,
        "vacuum": vacuum_status,
    }


def cleanup_old_data(days: int = 15):
    """Compatibilidad con el scheduler: delega en `prune_old_records`."""
    return prune_old_records(days=days, run_vacuum=True)


def fetch_spread_analysis(pair: str, hours: int = 24):
    """Obtiene el historial de spread_analysis."""
    conn = get_db_connection()
    cur = conn.cursor()
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=hours)).isoformat()
    cur.execute(
        "SELECT timestamp, spread_pct, avg_cost, avg_revenue FROM spread_analysis "
        "WHERE pair = ? AND timestamp >= ? ORDER BY timestamp ASC",
        (pair, cutoff)
    )
    rows = cur.fetchall()
    pass # conn.close()
    return [{"timestamp": r[0], "value": r[1], "cost": r[2], "revenue": r[3]} for r in rows]


def save_spread_analysis(pair: str, spread_pct: float, avg_cost: float, avg_revenue: float, details: str = ""):
    """Guarda un punto de datos de análisis de spread."""
    conn = get_db_connection()
    cur = conn.cursor()
    ts = datetime.now(timezone.utc).isoformat()
    cur.execute(
        "INSERT INTO spread_analysis (pair, timestamp, spread_pct, avg_cost, avg_revenue, details) VALUES (?,?,?,?,?,?)",
        (pair, ts, spread_pct, avg_cost, avg_revenue, details)
    )
    conn.commit()
    pass # conn.close()


def save_donation(user_id: str, amount: float, out_trade_no: str, currency: str = 'USDT'):
    """Registra una nueva intención de donación."""
    conn = get_db_connection()
    cur = conn.cursor()
    ts = datetime.now(timezone.utc).isoformat()
    cur.execute(
        "INSERT INTO donations (user_id, amount, currency, out_trade_no, timestamp) VALUES (?,?,?,?,?)",
        (user_id, amount, currency, out_trade_no, ts)
    )
    conn.commit()
    pass # conn.close()


def get_donation_by_trade_no(out_trade_no: str):
    """Busca una donación por su número de orden."""
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute("SELECT * FROM donations WHERE out_trade_no = ?", (out_trade_no,))
    row = cur.fetchone()
    pass # conn.close()
    if not row:
        return None
    # id, user_id, amount, currency, status, out_trade_no, transaction_id, timestamp
    return {
        "id": row[0],
        "user_id": row[1],
        "amount": row[2],
        "currency": row[3],
        "status": row[4],
        "out_trade_no": row[5]
    }


def update_donation_status(out_trade_no: str, status: str, transaction_id: str = None):
    """Actualiza el estado de una donación tras recibir el webhook."""
    conn = get_db_connection()
    cur = conn.cursor()
    if transaction_id:
        cur.execute(
            "UPDATE donations SET status = ?, transaction_id = ? WHERE out_trade_no = ?",
            (status, transaction_id, out_trade_no)
        )
    else:
        cur.execute(
            "UPDATE donations SET status = ? WHERE out_trade_no = ?",
            (status, out_trade_no)
        )
    conn.commit()
    pass # conn.close()


def get_user_donations(user_id: str):
    """Obtiene el historial de donaciones de un usuario."""
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute("SELECT * FROM donations WHERE user_id = ?", (user_id,))
    rows = cur.fetchall()
    pass # conn.close()
    return rows
def update_ad_lifecycle(ad_id: str, merchant_id: str, pair: str, side: str, price: float):
    """Actualiza o crea una entrada en el ciclo de vida del anuncio."""
    conn = get_db_connection()
    cur = conn.cursor()
    ts = datetime.now(timezone.utc).isoformat()
    
    # Intentar obtener estado actual
    cur.execute("SELECT last_price, price_changes FROM ad_lifecycle WHERE ad_id = ?", (ad_id,))
    row = cur.fetchone()
    
    if not row:
        # Nuevo anuncio
        cur.execute(
            """INSERT INTO ad_lifecycle 
               (ad_id, merchant_id, pair, side, first_seen, last_seen, price_changes, initial_price, last_price) 
               VALUES (?,?,?,?,?,?,0,?,?)""",
            (ad_id, merchant_id, pair, side, ts, ts, price, price)
        )
    else:
        last_price = row[0]
        price_changes = row[1]
        
        # Si el precio cambió, incrementar contador
        if abs(price - last_price) > 0.0001:
            price_changes += 1
            
        cur.execute(
            "UPDATE ad_lifecycle SET last_seen = ?, price_changes = ?, last_price = ? WHERE ad_id = ?",
            (ts, price_changes, price, ad_id)
        )
    
    conn.commit()
    pass # conn.close()


def save_ad_behavior(ad_id: str, price: float, volume: float, position: int):
    """Registra el estado actual de un anuncio en el historial de comportamiento."""
    conn = get_db_connection()
    cur = conn.cursor()
    ts = datetime.now(timezone.utc).isoformat()
    cur.execute(
        "INSERT INTO ad_behavior_history (ad_id, price, volume, position, timestamp) VALUES (?,?,?,?,?)",
        (ad_id, price, volume, position, ts)
    )
    conn.commit()
    pass # conn.close()


def cleanup_ad_history(days: int = 7):
    """Elimina historial detallado de anuncios para ahorrar espacio (retención corta)."""
    conn = get_db_connection()
    cur = conn.cursor()
    cutoff = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
    cur.execute("DELETE FROM ad_behavior_history WHERE timestamp < ?", (cutoff,))
    # Lifecycle se mantiene más tiempo para analytics, pero limpiamos ads inactivos > 30 días
    cutoff_lifecycle = (datetime.now(timezone.utc) - timedelta(days=30)).isoformat()
    cur.execute("DELETE FROM ad_lifecycle WHERE last_seen < ?", (cutoff_lifecycle,))
    conn.commit()
    pass # conn.close()
