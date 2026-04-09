import sqlite3
import json
from datetime import datetime, timedelta, timezone
from core.user_db import DB_PATH

def analyze_growth_metrics():
    """
    Analiza métricas de crecimiento, retención y conversión usando SQL puro para optimizar RAM.
    """
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    
    try:
        # 1. Crecimiento de Usuarios (Nuevos usuarios por semana)
        cur.execute('''
            SELECT first_week, COUNT(*) 
            FROM (
                SELECT user_id, 
                       strftime('%Y-%W', MIN(timestamp)) as first_week 
                FROM bot_usage_logs 
                GROUP BY user_id
            ) 
            GROUP BY first_week
            ORDER BY first_week DESC
            LIMIT 5
        ''')
        growth_per_week = dict(cur.fetchall())
        
        # 2. Conversión Pro (Prospectos que tocaron límite)
        cur.execute('''
            SELECT COUNT(DISTINCT user_id) 
            FROM bot_usage_logs 
            WHERE result = 'USER_LIMIT_REACHED'
        ''')
        total_hit_limit = cur.fetchone()[0]
        
        # 3. Retención de Cohortes (Simplificada)
        now = datetime.now(timezone.utc)
        this_week_start = (now - timedelta(days=now.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)
        last_week_start = this_week_start - timedelta(days=7)
        
        # Usuarios semana pasada
        cur.execute('''
            SELECT COUNT(DISTINCT user_id) FROM bot_usage_logs 
            WHERE timestamp >= ? AND timestamp < ?
        ''', (last_week_start.isoformat(), this_week_start.isoformat()))
        last_week_count = cur.fetchone()[0] or 0
        
        # Usuarios retenidos
        cur.execute('''
            SELECT COUNT(DISTINCT user_id) FROM bot_usage_logs 
            WHERE timestamp >= ? AND user_id IN (
                SELECT DISTINCT user_id FROM bot_usage_logs 
                WHERE timestamp >= ? AND timestamp < ?
            )
        ''', (this_week_start.isoformat(), last_week_start.isoformat(), this_week_start.isoformat()))
        retained_count = cur.fetchone()[0] or 0
        
        retention_rate = (retained_count / last_week_count * 100) if last_week_count > 0 else 0
        
        # Usuarios activos esta semana
        cur.execute('SELECT COUNT(DISTINCT user_id) FROM bot_usage_logs WHERE timestamp >= ?', (this_week_start.isoformat(),))
        active_this_week = cur.fetchone()[0] or 0
            
        return {
            "weekly_growth": growth_per_week,
            "total_pro_prospects": total_hit_limit,
            "retention_rate_w1": retention_rate,
            "total_active_users": active_this_week
        }
    finally:
        conn.close()

def estimate_profitability():
    """
    Calcula rentabilidad actual y potencial.
    """
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    
    # Precios estimados (Placeholders)
    PRICES = {
        "FREE": 0,
        "PRO": 15,    # $15/mes
        "WHALE": 50,  # $50/mes
        "ADMIN": 0
    }
    
    try:
        cur.execute("SELECT tier, COUNT(*) FROM user_preferences GROUP BY tier")
        tiers = dict(cur.fetchall())
        
        current_mr_monthly = sum(tiers.get(t, 0) * PRICES[t] for t in PRICES)
        
        # Potencial: Si el 10% de los que tocan el límite se pasan a PRO
        cur.execute("SELECT COUNT(DISTINCT user_id) FROM bot_usage_logs WHERE result = 'USER_LIMIT_REACHED'")
        prospects = cur.fetchone()[0]
        potential_conversion = (prospects * 0.10) * PRICES["PRO"]
        
        return {
            "current_mrr": current_mr_monthly,
            "potential_mrr_growth": potential_conversion,
            "tier_distribution": tiers
        }
    finally:
        conn.close()

def get_growth_report_md():
    """Genera un reporte formateado en Markdown para Telegram."""
    stats = analyze_growth_metrics()
    profit = estimate_profitability()
    
    lines = [
        "🚀 <b>GROWTH & REVENUE REPORT</b>",
        "",
        "<b>📈 Métricas de Crecimiento</b>",
        f"• Usuarios Activos (Semana): {stats['total_active_users']}",
        f"• Retención W1: <b>{stats['retention_rate_w1']:.1f}%</b>",
        f"• Prospectos PRO pend: {stats['total_pro_prospects']}",
        "",
        "<b>💰 Análisis de Rentabilidad</b>",
        f"• MRR Actual Est.: <b>${profit['current_mrr']}</b>",
        f"• Upside Potencial (10% conv): <b>+${profit['potential_mrr_growth']:.0f}/mes</b>",
        "",
        "<b>📊 Distribución de Clientes</b>"
    ]
    
    dist = profit['tier_distribution']
    for t in ["FREE", "PRO", "WHALE"]:
        count = dist.get(t, 0)
        lines.append(f"  └ {t}: {count}")
        
    lines.append("\n💡 <i>Estrategia:</i> Incrementar retención W1 mediante notificaciones push de oportunidades de arbitraje.")
    
    return "\n".join(lines)
