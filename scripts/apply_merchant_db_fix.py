import sqlite3
import shutil
from pathlib import Path
import os
import sys

BASE_DIR = Path(__file__).resolve().parent.parent
DB_PATH = BASE_DIR / "data" / "p2p_data.db"
BACKUP_PATH = BASE_DIR / "data" / "p2p_data.db.backup_pre_merchant_fix"

def apply_fix():
    print(f"Buscando base de datos en {DB_PATH}...")
    if not DB_PATH.exists():
        print(f"Error: No se encontró la base de datos en {DB_PATH}.")
        sys.exit(1)
        
    print(f"1. Creando backup en {BACKUP_PATH}...")
    try:
        shutil.copy2(DB_PATH, BACKUP_PATH)
        print("Backup creado con éxito.")
    except Exception as e:
        print(f"Error al crear backup: {e}")
        sys.exit(1)

    print("2. Conectando a la base de datos...")
    try:
        conn = sqlite3.connect(DB_PATH)
        cur = conn.cursor()
        
        print("3. Creando índice compuesto (merchant_id, timestamp)...")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_merchant_history_merchant_ts ON merchant_history(merchant_id, timestamp);")
        
        print("4. Limpiando historial de merchant_history...")
        cur.execute("DELETE FROM merchant_history;")
        
        print("5. Optimizando DB (VACUUM)...")
        cur.execute("VACUUM;")
        
        print("6. Verificando integridad...")
        cur.execute("PRAGMA integrity_check;")
        result = cur.fetchone()
        print(f"Integridad: {result[0]}")
        
        print("7. Verificando el nuevo query plan...")
        cur.execute("EXPLAIN QUERY PLAN SELECT price, position FROM merchant_history WHERE merchant_id = 'test' AND timestamp > '2026-01-01' ORDER BY timestamp ASC;")
        plan = cur.fetchall()
        for row in plan:
            print(f"Plan: {row}")
            if "USE TEMP B-TREE FOR ORDER BY" in str(row):
                print("ADVERTENCIA: TEMP B-TREE todavía se está usando.")
            
        conn.commit()
        conn.close()
        print("\nFix aplicado correctamente. Ya puedes reiniciar el bot con `pm2 restart bot_gram`.")
        
    except Exception as e:
        print(f"Error operando en la base de datos: {e}")
        sys.exit(1)

if __name__ == "__main__":
    apply_fix()
