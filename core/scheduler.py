import logging
from datetime import datetime
from core import snapshot

log = logging.getLogger(__name__)


def start_scheduler(
    config,
    fetch_interval: int = 300,
    snapshot_interval: int = 300,
    prune_interval_hours: int = 24,
    prune_days: int = 7,
):
    """Start a background scheduler for periodic fetch, snapshot and daily DB pruning.
    If `apscheduler` is not available, return a dummy scheduler with `shutdown()`.
    """
    try:
        from apscheduler.schedulers.background import BackgroundScheduler
    except Exception:
        log.warning("apscheduler not available; scheduler disabled (fallback).")

        class DummySched:
            def shutdown(self):
                pass

            def get_job(self, job_id):
                return None

            def get_jobs(self):
                return []

        return DummySched()

    sched = BackgroundScheduler()

    def job_snapshot():
        log.info(f"[{datetime.utcnow().isoformat()}] Scheduler: Ejecutando create_and_store_snapshots")
        try:
            snapshot.create_and_store_snapshots(config)
        except Exception as e:
            log.exception(f"Error en job_snapshot: {e}")

    def job_merchant_stats():
        log.info("Scheduler: Actualizando merchant_stats...")
        try:
            from core.merchant_stats import store_hourly_merchant_stats
            store_hourly_merchant_stats()
        except Exception as e:
            log.exception(f"Error en job_merchant_stats: {e}")

    def job_cleanup_db():
        log.info(f"Scheduler: Ejecutando poda diaria de DB (retención {prune_days} días)...")
        try:
            from core.db import prune_old_records
            res = prune_old_records(days=prune_days, run_vacuum=False)
            log.info(
                "Scheduler: Poda DB completada (eliminados=%s, wal_checkpoint=%s, vacuum=%s)",
                res.get("total_deleted", 0),
                res.get("wal_checkpoint"),
                res.get("vacuum"),
            )
            return res
        except Exception as e:
            log.exception(f"Error en job_cleanup_db: {e}")

    def job_collect_spread():
        """Job periódico para persistencia del spread. 
        Recolecta el último estado de la RAM y lo guarda en DB para análisis histórico.
        """
        from services.analytics.spread import _get_latest_snapshot
        from core.db import save_spread_analysis
        from statistics import mean

        def safe_mean(data):
            if not data: return 0.0
            return mean(data)

        try:
            exchanges = ["BINANCE", "BYBIT"]
            for ex in exchanges:
                for pair in config.get('pares', []):
                    compound_pair = f"{ex}_{pair}"
                    snap = _get_latest_snapshot(compound_pair)
                    
                    if snap and snap.ads:
                        buys = sorted([a for a in snap.ads if a.side == 'buy'], key=lambda x: x.price)
                        sells = sorted([a for a in snap.ads if a.side == 'sell'], key=lambda x: x.price, reverse=True)
                        
                        if buys and sells:
                            avg_cost = safe_mean([ad.price for ad in buys[:20]])
                            avg_revenue = safe_mean([ad.price for ad in sells[:20]])
                            spread = ((avg_cost - avg_revenue) / avg_revenue * 100) if avg_revenue > 0 else 0
                            
                            save_spread_analysis(
                                pair=compound_pair,
                                spread_pct=round(spread, 4),
                                avg_cost=round(avg_cost, 6),
                                avg_revenue=round(avg_revenue, 6),
                                details=f"Snap at {snap.timestamp}"
                            )
        except Exception as e:
            log.error(f"Error en job_collect_spread: {e}")

    sched.add_job(job_snapshot, "interval", seconds=snapshot_interval, id="snapshot_job")
    sched.add_job(job_merchant_stats, "interval", hours=1, id="merchant_stats_job")
    sched.add_job(job_collect_spread, "interval", hours=1, id="spread_history_job")
    sched.add_job(job_cleanup_db, "interval", hours=prune_interval_hours, id="db_pruning_job")

    sched.start()
    log.info(
        f"Scheduler iniciado (fetch every {fetch_interval}s, snapshot every {snapshot_interval}s, "
        f"db pruning every {prune_interval_hours}h retaining {prune_days}d)"
    )
    return sched
