import { useState, useEffect, useCallback } from 'react';

// Configuración de API dinámica: Relativa para Producción/VPS, Absoluta para dev local
const API_URL = import.meta.env.VITE_API_URL || ""; 

export function useMarketStream(useMock = false, pair = 'USDT-COP', exchange = 'Binance') {
  const [data, setData] = useState(null);
  const [status, setStatus] = useState('disconnected');

  const getMockData = useCallback((ex = 'Binance', p = 'USDT-COP') => {
    // Definir base de precios realista según el feedback del usuario (COP 3620.99)
    let basePrice = 3620.99;
    if (p.includes('VES')) basePrice = ex === 'Binance' ? 36.45 : 36.80;
    else if (p.includes('ARS')) basePrice = ex === 'Binance' ? 1025.50 : 1042.30;
    else if (p.includes('CLP')) basePrice = ex === 'Binance' ? 942.10 : 953.75;
    else basePrice = ex === 'Binance' ? 3620.99 : 3658.45; // Default COP
    
    // Simular movimiento (Dynamic Movement)
    const jitter = (Math.random() - 0.5) * (basePrice * 0.0005);
    const finalBase = basePrice + jitter;

    return {
      mpi: { score: 72 + Math.random() * 5, state: 'BULLISH_STABILITY' },
      volume_flow: {
        buy_pressure: 85420.5 + (Math.random() * 1000),
        sell_pressure: 42310.2 + (Math.random() * 1000),
        delta_surplus: 43110.3,
      },
      walls: [
        { side: 'sell', price: finalBase + 15.5, volume: 15400, merchant: 'Wall_Hunter_01' },
      ],
      merchants: [
        { nickname: 'AlphaTrader', automation_score: 95, classification: 'BOT' },
        { nickname: 'Merchant_XP', automation_score: 12, classification: 'HUMAN' }
      ],
      market_depth: [
        { price: finalBase + 0.5, flow: 85, type: 'sell' },
        { price: finalBase + 1.2, flow: 45, type: 'sell' },
        { price: finalBase + 2.5, flow: 92, type: 'sell' },
        { price: finalBase + 3.1, flow: 30, type: 'sell' },
        { price: finalBase + 4.9, flow: 65, type: 'sell' },
        { price: finalBase + 6.0, flow: 15, type: 'sell' },
        { price: finalBase + 8.4, flow: 88, type: 'sell' },
        { price: finalBase + 12.8, flow: 10, type: 'sell' },
        { price: finalBase + 15.0, flow: 55, type: 'sell' }
      ],
      buy_depth: [
        { price: finalBase - 0.1, flow: 80, type: 'buy' },
        { price: finalBase - 0.5, flow: 40, type: 'buy' },
        { price: finalBase - 1.2, flow: 90, type: 'buy' }
      ],
      timestamp: new Date().toISOString(),
      is_mock: true
    };
  }, []);

  useEffect(() => {
    if (useMock) {
      const interval = setInterval(() => {
        setData(getMockData(exchange, pair));
        setStatus('conectado (simulación)');
      }, 1500); // Actualización más rápida para sensación de realismo
      return () => clearInterval(interval);
    }

    let isMounted = true;
    const pullData = async () => {
      try {
        const response = await fetch(`${API_URL}/api/v3/pulse?pair=${pair}&exchange=${exchange}`);
        if (!response.ok) throw new Error('API Error');
        const json = await response.json();
        
        if (isMounted) {
          setData({
              mpi: json.mpi, 
              volume_flow: {
                  buy_pressure: json.flow?.rotated_buy ?? 0,
                  sell_pressure: json.flow?.rotated_sell ?? 0,
                  delta_surplus: json.flow?.delta_surplus ?? 0
              },
              walls: json.walls || [],
              merchants: json.merchants || [],
              market_depth: json.market_depth || [],
              buy_depth: json.buy_depth || [],
              timestamp: json.ts_utc
          });
          setStatus('conectado (streaming)');
        }
      } catch (err) {
        if (isMounted) setStatus('desconectado');
      }
    };

    pullData();
    const pollInterval = setInterval(pullData, 2000);

    return () => {
      isMounted = false;
      clearInterval(pollInterval);
    };
  }, [useMock, getMockData, pair, exchange]);

  return { data, status };
}
