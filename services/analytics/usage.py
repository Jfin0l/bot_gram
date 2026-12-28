import html
import json
from datetime import datetime, timedelta, timezone
from core.user_db import get_db_connection

def generate_cso_report(mode: str = "resumen", target_id: str = None) -> str:
    """Genera reportes especializados para el CSO (Director de Estrategia)."""
    conn = get_db_connection()
    cur = conn.cursor()
    
    now = datetime.now(timezone.utc)
    week_ago = (now - timedelta(days=7)).isoformat()

    try:
        if mode == "admin":
            return _generate_admin_report(cur, week_ago)
        elif mode == "mercado":
            return _generate_market_report(cur, week_ago)
        elif mode == "user":
            if target_id:
                return _generate_user_detail_report(cur, target_id, week_ago)
            else:
                return _generate_top_users_report(cur, week_ago)
        elif mode == "growth":
            from services.analytics.growth_engine import get_growth_report_md
            return get_growth_report_md()
        else:
            return _generate_resumen_report(cur, week_ago)
    except Exception as e:
        import logging
        logging.getLogger(__name__).exception("Error en generate_cso_report")
        return f"⚠️ Error generando reporte CSO ({mode}): {html.escape(str(e))}"

def _generate_resumen_report(cur, week_ago) -> str:
    # 1. Usuarios recurrentes
    cur.execute('''
        SELECT user_id, COUNT(DISTINCT substr(timestamp, 1, 10)) as days_active
        FROM bot_usage_logs WHERE timestamp >= ? GROUP BY user_id
    ''', (week_ago,))
    retention_rows = cur.fetchall()
    total_users_week = len(retention_rows)
    traders_reales = sum(1 for row in retention_rows if row[1] >= 3)
    
    # 2. Power users (Agotaron 15 solicitudes en 1 día)
    cur.execute('''
        SELECT user_id, substr(timestamp, 1, 10) as day, COUNT(*) as reqs
        FROM bot_usage_logs WHERE timestamp >= ? AND result != 'CAPACITY_FULL'
        GROUP BY user_id, day HAVING reqs >= 15
    ''', (week_ago,))
    power_user_rows = cur.fetchall()
    power_users_count = len(set([row[0] for row in power_user_rows]))

    # 3. Escasez
    cur.execute('''
        SELECT substr(timestamp, 1, 10) as day, COUNT(DISTINCT user_id) as users_count
        FROM bot_usage_logs WHERE timestamp >= ? GROUP BY day HAVING users_count >= 30
    ''', (week_ago,))
    dias_llenos = len(cur.fetchall())

    # 4. Sticky Factor (Retención día a día)
    yesterday_str = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()[:10]
    today_str = datetime.now(timezone.utc).isoformat()[:10]
    
    cur.execute("SELECT DISTINCT user_id FROM bot_usage_logs WHERE timestamp LIKE ?", (f"{yesterday_str}%",))
    yesterday_users = {r[0] for r in cur.fetchall()}
    cur.execute("SELECT DISTINCT user_id FROM bot_usage_logs WHERE timestamp LIKE ?", (f"{today_str}%",))
    today_users = {r[0] for r in cur.fetchall()}
    
    returned = len(yesterday_users.intersection(today_users))
    sticky = (returned / len(yesterday_users) * 100) if yesterday_users else 0

    lines = [
        "📊 <b>REPORTE RESUMEN CSO</b>",
        f"• Usuarios únicos (7d): {total_users_week}",
        f"• Traders Reales (>3d): {traders_reales}",
        f"• Power Users (15 reqs): {power_users_count}",
        f"• Días a tope (30 slots): {dias_llenos}",
        f"• <b>Sticky Factor (24h): {sticky:.1f}%</b>",
        "",
        "💡 Usa <code>/cso admin</code>, <code>/cso mercado</code> o <code>/cso user ID</code> para más detalle."
    ]
    return "\n".join(lines)

def _generate_admin_report(cur, week_ago) -> str:
    # 1. Distribución de Tiers
    cur.execute("SELECT tier, COUNT(*) FROM user_preferences GROUP BY tier")
    tiers = cur.fetchall()
    
    # 2. Señales de Conversión (Límites alcanzados por FREE)
    cur.execute('''
        SELECT COUNT(DISTINCT user_id) FROM bot_usage_logs 
        WHERE result = 'USER_LIMIT_REACHED' AND timestamp >= ?
    ''', (week_ago,))
    potencial_pro = cur.fetchone()[0]
    
    # 3. Eficiencia de Waitlist (Tiempo promedio de promoción en minutos)
    cur.execute('''
        SELECT AVG((julianday(promoted_at) - julianday(timestamp)) * 1440) 
        FROM daily_waitlist WHERE status = 'PROMOTED' AND timestamp >= ?
    ''', (week_ago,))
    avg_wait = cur.fetchone()[0] or 0

    # 4. Salud del Sistema (Errores vs Éxitos)
    cur.execute('''
        SELECT result, COUNT(*) FROM bot_usage_logs 
        WHERE timestamp >= ? GROUP BY result
    ''', (week_ago,))
    results = dict(cur.fetchall())
    total = sum(results.values()) or 1
    err_rate = (results.get('ERROR', 0) / total) * 100

    lines = [
        "👑 <b>CSO: DASHBOARD ADMINISTRATIVO</b>",
        "",
        "<b>📈 Embudo de Monetización</b>",
        f"• Conversión: <b>{potencial_pro}</b> usuarios FREE tocaron el límite (Target PRO).",
        "• Distribución Tiers:",
    ]
    for t_name, count in tiers:
        lines.append(f"  └ {t_name}: {count}")
    
    lines.extend([
        "",
        "<b>⌛ Gestión de Capacidad</b>",
        f"• Espera promedio: {avg_wait:.1f} min en Waitlist.",
        f"• Tasa de Error: {err_rate:.2f}%",
        "",
        "<b>🛠️ Herramientas Admin:</b>",
        "• <code>/announce [msg]</code>",
        "• <code>/tier [id] [NIVEL]</code>",
        "• <code>/exc [id] [dias]</code>"
    ])
    return "\n".join(lines)

def _generate_market_report(cur, week_ago) -> str:
    # 1. Popularidad de Pares/Exchanges
    cur.execute('''
        SELECT json_extract(details, '$.exchange') as ex, COUNT(*) as c
        FROM bot_usage_logs WHERE timestamp >= ? AND details IS NOT NULL
        GROUP BY ex ORDER BY c DESC
    ''', (week_ago,))
    exch_stats = cur.fetchall()
    
    # 2. Comandos más usados
    cur.execute('''
        SELECT command, COUNT(*) as c FROM bot_usage_logs 
        WHERE timestamp >= ? GROUP BY command ORDER BY c DESC LIMIT 5
    ''', (week_ago,))
    cmds = cur.fetchall()
    
    # 3. Peak Hour (Hora de mayor tráfico UTC)
    cur.execute('''
        SELECT substr(timestamp, 12, 2) as hour, COUNT(*) as count 
        FROM bot_usage_logs WHERE timestamp >= ? 
        GROUP BY hour ORDER BY count DESC LIMIT 1
    ''', (week_ago,))
    peak = cur.fetchone()
    peak_h = peak[0] if peak else "N/A"

    lines = [
        "📈 <b>CSO: INTELIGENCIA DE MERCADO</b>",
        "",
        "<b>⚡ Interés por Exchange</b>",
    ]
    for ex, c in exch_stats:
        if ex: lines.append(f"• {ex.capitalize()}: {c} consultas")
    
    lines.extend(["", "<b>🔥 Comandos Hot</b>"])
    for cmd, c in cmds:
        lines.append(f"• {cmd}: {c}")
        
    lines.append(f"\n⏰ <b>Hora Pico:</b> {peak_h}:00 UTC")
    lines.append("\n💡 <i>Métrica sugerida:</i> El 80% de los usuarios busca rapidez sobre profundidad.")
    return "\n".join(lines)

def _generate_top_users_report(cur, week_ago) -> str:
    """Genera resumen de actividad beta (Telegram + Web) de los usuarios más activos de la semana."""
    cur.execute('''
        SELECT
            user_id,
            SUM(CASE WHEN command LIKE 'WEB:%' THEN 0 ELSE 1 END) as tg_count,
            SUM(CASE WHEN command LIKE 'WEB:%' THEN 1 ELSE 0 END) as web_count,
            COUNT(*) as total_count
        FROM bot_usage_logs
        WHERE timestamp >= ? AND result NOT IN ('BANNED', 'LIMIT_USER', 'USER_LIMIT_REACHED')
        GROUP BY user_id
        ORDER BY total_count DESC
        LIMIT 15
    ''', (week_ago,))
    rows = cur.fetchall()

    if not rows:
        return "⚠️ No se detectó actividad de usuarios en los últimos 7 días."

    # Top comandos en Telegram (excluyendo eventos WEB:)
    cur.execute('''
        SELECT command, COUNT(*) as c
        FROM bot_usage_logs
        WHERE timestamp >= ?
          AND command NOT LIKE 'WEB:%'
          AND result NOT IN ('BANNED', 'LIMIT_USER', 'USER_LIMIT_REACHED')
        GROUP BY command
        ORDER BY c DESC
        LIMIT 5
    ''', (week_ago,))
    top_tg_cmds = cur.fetchall()

    # Top endpoints en Web
    cur.execute('''
        SELECT command, COUNT(*) as c
        FROM bot_usage_logs
        WHERE timestamp >= ?
          AND command LIKE 'WEB:%'
        GROUP BY command
        ORDER BY c DESC
        LIMIT 5
    ''', (week_ago,))
    top_web_cmds = cur.fetchall()

    lines = ["🏆 <b>ACTIVIDAD DE USUARIOS BETA (7d)</b>", ""]
    lines.append("<code>Pos  User ID         TG    Web   Total</code>")
    lines.append("<code>---  --------------  ----  ----  -----</code>")

    for i, (uid, tg_c, web_c, total_c) in enumerate(rows, 1):
        display_id = str(uid)[:14]
        lines.append(f"<code>{i:2d}.  {display_id:<14}  {tg_c:>4}  {web_c:>4}  {total_c:>5}</code>")

    if top_tg_cmds:
        lines.extend(["", "<b>🤖 Top Comandos Telegram (7d):</b>"])
        for cmd, c in top_tg_cmds:
            lines.append(f"  └ <code>{html.escape(str(cmd))}</code> ({c})")

    if top_web_cmds:
        lines.extend(["", "<b>🌐 Top Consultas Web (7d):</b>"])
        for cmd, c in top_web_cmds:
            clean_path = str(cmd).replace("WEB:", "", 1)
            lines.append(f"  └ <code>{html.escape(clean_path)}</code> ({c})")

    lines.append("\n💡 Usa <code>/user [ID]</code> para ver el detalle de un usuario específico.")
    return "\n".join(lines)

def _generate_user_detail_report(cur, target_id: str, week_ago) -> str:
    # Info base
    cur.execute("SELECT currency, exchange, tier, web_token FROM user_preferences WHERE user_id = ?", (target_id,))
    pref = cur.fetchone()

    # Actividad separada Telegram vs Web
    cur.execute('''
        SELECT
            SUM(CASE WHEN command LIKE 'WEB:%' THEN 0 ELSE 1 END) as tg_reqs,
            SUM(CASE WHEN command LIKE 'WEB:%' THEN 1 ELSE 0 END) as web_reqs,
            COUNT(DISTINCT substr(timestamp, 1, 10)) as days_active
        FROM bot_usage_logs WHERE user_id = ? AND timestamp >= ?
    ''', (target_id, week_ago))
    row = cur.fetchone()
    tg_reqs = row[0] or 0
    web_reqs = row[1] or 0
    days_active = row[2] or 0
    total_reqs = tg_reqs + web_reqs

    # Comandos favoritos en Telegram
    cur.execute('''
        SELECT command, COUNT(*) as c FROM bot_usage_logs
        WHERE user_id = ? AND timestamp >= ? AND command NOT LIKE 'WEB:%'
        GROUP BY command ORDER BY c DESC LIMIT 5
    ''', (target_id, week_ago))
    fav_tg_cmds = cur.fetchall()

    # Endpoints favoritos en Web
    cur.execute('''
        SELECT command, COUNT(*) as c FROM bot_usage_logs
        WHERE user_id = ? AND timestamp >= ? AND command LIKE 'WEB:%'
        GROUP BY command ORDER BY c DESC LIMIT 5
    ''', (target_id, week_ago))
    fav_web_cmds = cur.fetchall()

    if not total_reqs and not pref:
        return f"❓ Usuario <b>{html.escape(str(target_id))}</b> no encontrado en los registros de la semana."

    has_web_token = bool(pref and len(pref) > 3 and pref[3])
    lines = [
        "👤 <b>CSO: PERFIL DE USUARIO BETA</b>",
        f"• ID: <code>{html.escape(str(target_id))}</code>",
        f"• Tier: <b>{pref[2] if pref else 'FREE'}</b>",
        f"• Preferencias: {pref[1] if pref else 'Binance'} | {pref[0] if pref else 'COP'}",
        f"• Token Web: {'✅ Activo' if has_web_token else '— Sin generar'}",
        "",
        "<b>📊 Actividad (7d)</b>",
        f"• Comandos Telegram: <b>{tg_reqs}</b>",
        f"• Consultas Web: <b>{web_reqs}</b>",
        f"• Total interacciones: <b>{total_reqs}</b> ({days_active} día(s) activo)",
    ]

    if fav_tg_cmds:
        lines.append("• Top Comandos Telegram:")
        for cmd, c in fav_tg_cmds:
            lines.append(f"  └ <code>{html.escape(str(cmd))}</code> ({c})")

    if fav_web_cmds:
        lines.append("• Top Consultas Web:")
        for cmd, c in fav_web_cmds:
            clean_path = str(cmd).replace("WEB:", "", 1)
            lines.append(f"  └ <code>{html.escape(clean_path)}</code> ({c})")

    return "\n".join(lines)
