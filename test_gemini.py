import asyncio
from services.ai.gemini_client import get_analyst
async def main():
    analyst = get_analyst()
    resp = await analyst.ask("como ha estado de movido el mercado en binance?", [{"type": "volume_analysis", "vol_buy": 1300000, "vol_sell": 800000, "ratio": 1.625}])
    print("RESPONSE:")
    print(resp)

asyncio.run(main())
