import sqlite3
import os
from core.db import DB_PATH

def migrate():
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    
    tables_with_pair = [
        "snapshots", "aggregated_prices", "events", 
        "market_metrics_history", "spread_analysis",
        "merchant_history", "merchant_stats", "ad_lifecycle"
    ]
    
    for table in tables_with_pair:
        try:
            # We add BINANCE_ prefix to any pair that doesn't have an underscore already
            # assuming existing data is "USDT-COP" etc.
            print(f"Migrating table {table}...")
            cur.execute(f"UPDATE {table} SET pair = 'BINANCE_' || pair WHERE INSTR(pair, '_') = 0;")
        except sqlite3.OperationalError as e:
            print(f"Skipping {table} or error: {e}")
            pass
            
    conn.commit()
    conn.close()
    print("Migration complete!")

if __name__ == '__main__':
    migrate()
