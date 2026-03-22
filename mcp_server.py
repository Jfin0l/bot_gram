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
            return (
                f"📊 ESTADO DEL MERCADO ({pair})\n"
                f"- MPI: {data['mpi']['score']} ({data['mpi']['state']})\n"
                f"- Flujo Compra (USDT/min): {data['flow']['velocity']['buy']}\n"
                f"- Excedente (Surplus): {data['flow']['delta_surplus']} USDT\n"
                f"- Muros principales: {len(data['walls'])} detectados."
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
            comp = data['components']
            return (
                f"🧭 RÉGIMEN ANALÍTICO ({pair})\n"
                f"- Fase: {data['regime']}\n"
                f"- Compresión Spread: {comp['compression_sc']['value']:.2f}\n"
                f"- Intensidad Refresco: {comp['refresh_rp']['value']:.2f}\n"
                f"- Desequilibrio Liq: {comp['liquid_imbalance_li']['value']:.2f}\n"
                f"- Resiliencia Prof: {comp['depth_resilience_vs']['value']:.2f}"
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
            tel = data['telemetry']
            return (
                f"🌡️ SALUD DEL SISTEMA\n"
                f"- Status: {data['status']}\n"
                f"- Tasa de Éxito: {tel['success_rate']}%\n"
                f"- Scrapes Totales: {tel['total_scrapes']}\n"
                f"- Scrapes/Hora: {tel['scrapes_per_hour_avg']}\n"
                f"- Último Error: {tel['last_error'] or 'Ninguno'}"
            )
        except Exception as e:
            return f"Error consultando Salud: {str(e)}"

if __name__ == "__main__":
    mcp.run()
