from mcp.server.fastmcp import FastMCP
import httpx
import os
from typing import Optional

# Inicializar Servidor MCP para FastMoney Bot
mcp = FastMCP("FastMoney Intelligence")

# Configuración Interna
API_BASE_URL = os.getenv("BASE_URL", "http://127.0.0.1:8000")
INTERNAL_KEY = os.getenv("API_KEY") or os.getenv("INTERNAL_API_KEY") or "fastmoney_dashboard_v3"
HEADERS = {"x-api-key": INTERNAL_KEY}

@mcp.tool()
async def get_market_pulse(pair: str = "USDT-COP") -> str:
    """
    Obtiene el estado actual del mercado P2P en tiempo real.
    Retorna MPI, Flujo de Volumen y Muros Detectados.
    """
    async with httpx.AsyncClient() as client:
        try:
            r = await client.get(f"{API_BASE_URL}/api/v3/pulse", params={"pair": pair}, headers=HEADERS)
            r.raise_for_status()
            data = r.json()
            
            # Extraer MPI con fallbacks
            mpi = data.get('mpi', {})
            score = mpi.get('score', 'N/A')
            state = mpi.get('state', 'Desconocido')
            
            # Extraer Flow con fallbacks
            flow = data.get('flow', {})
            rotated_buy = flow.get('rotated_buy') or flow.get('velocity', {}).get('buy', 0)
            delta_surplus = flow.get('delta_surplus', 0)
            
            # Extraer Muros
            walls = data.get('walls', [])
            
            return (
                f"📊 ESTADO DEL MERCADO ({pair})\n"
                f"- MPI: {score} ({state})\n"
                f"- Flujo Compra (Rotación): {rotated_buy} USDT/min\n"
                f"- Excedente (Surplus): {delta_surplus} USDT\n"
                f"- Muros principales: {len(walls)} detectados."
            )
        except Exception as e:
            return f"Error consultando Pulse: {str(e)}"

@mcp.tool()
async def get_analytics_regime(pair: str = "USDT-COP") -> str:
    """
    Retorna el desglose técnico del régimen de mercado (MPI Components).
    Ideal para análisis profundo de competitividad y liquidez.
    """
    async with httpx.AsyncClient() as client:
        try:
            r = await client.get(f"{API_BASE_URL}/api/v3/analytics/regime", params={"pair": pair}, headers=HEADERS)
            r.raise_for_status()
            data = r.json()
            comp = data.get('components', {})
            
            if not comp:
                return f"🧭 RÉGIMEN ANALÍTICO ({pair})\n- Estado: {data.get('regime', 'Sin datos')}\n- Nota: Componentes no disponibles en este momento."
            
            def get_val(key):
                return comp.get(key, {}).get('value', 0.0)

            return (
                f"🧭 RÉGIMEN ANALÍTICO ({pair})\n"
                f"- Fase: {data.get('regime', 'N/A')}\n"
                f"- Compresión Spread: {get_val('compression_sc'):.2f}\n"
                f"- Intensidad Refresco: {get_val('refresh_rp'):.2f}\n"
                f"- Desequilibrio Liq: {get_val('liquid_imbalance_li'):.2f}\n"
                f"- Resiliencia Prof: {get_val('depth_resilience_vs'):.2f}"
            )
        except Exception as e:
            return f"Error consultando Régimen: {str(e)}"

@mcp.tool()
async def get_system_health() -> str:
    """
    Verifica el estado de salud del Worker y la API.
    Retorna tasa de éxito de scrapes y uptime.
    """
    async with httpx.AsyncClient() as client:
        try:
            r = await client.get(f"{API_BASE_URL}/api/v3/system/pulse-meta", headers=HEADERS)
            r.raise_for_status()
            data = r.json()
            tel = data.get('telemetry', {})
            return (
                f"🌡️ SALUD DEL SISTEMA\n"
                f"- Status: {data.get('status', 'N/A')}\n"
                f"- Tasa de Éxito: {tel.get('success_rate', 0)}%\n"
                f"- Scrapes Totales: {tel.get('total_scrapes', 0)}\n"
                f"- Scrapes/Hora: {tel.get('scrapes_per_hour_avg', 0)}\n"
                f"- Último Error: {tel.get('last_error') or 'Ninguno'}"
            )
        except Exception as e:
            return f"Error consultando Salud: {str(e)}"

if __name__ == "__main__":
    mcp.run()
