import { useState, useEffect, useCallback } from 'react';

// Configuración de API dinámica: Relativa para Producción/VPS, Absoluta para dev local
const API_URL = import.meta.env.VITE_API_URL || ""; 
const PULSE_ENDPOINT = `${API_URL}/api/v3/pulse`;

export function useMarketStream(useMock = false, pair = 'USDT-COP', exchange = 'Binance') {
  const [data, setData] = useState(null);
  const [status, setStatus] = useState('disconnected');

  const getMockData = useCallback((ex = 'Binance') => {
    // Simular precios diferentes por exchange
    const basePrice = ex === 'Binance' ? 3620.5 : 3658.2;
    
    return {
      mpi: { score: 75.5, state: 'BULLISH_STABILITY' },
      volume_flow: {
        buy_pressure: 85420.5,
        sell_pressure: 42310.2,
        delta_surplus: 43110.3,
      },
      walls: [
        { side: 'sell', price: basePrice + 15.5, volume: 15400, merchant: 'Wall_Hunter_01' },
      ],
      merchants: [
        { nickname: 'AlphaTrader', automation_score: 95, classification: 'BOT' },
        { nickname: 'Merchant_XP', automation_score: 12, classification: 'HUMAN' }
      ],
      market_depth: [
        { price: basePrice + 0.5, flow: 85, type: 'sell' },
        { price: basePrice + 2.2, flow: 45, type: 'sell' },
        { price: basePrice + 5.5, flow: 92, type: 'sell' },
        { price: basePrice + 8.1, flow: 30, type: 'sell' },
        { price: basePrice + 12.9, flow: 65, type: 'sell' },
        { price: basePrice + 15.0, flow: 15, type: 'sell' },
        { price: basePrice + 18.4, flow: 88, type: 'sell' },
        { price: basePrice + 22.8, flow: 10, type: 'sell' },
        { price: basePrice + 25.0, flow: 55, type: 'sell' }
      ],
      buy_depth: [
        { price: basePrice - 0.5, flow: 80, type: 'buy' },
        { price: basePrice - 2.0, flow: 40, type: 'buy' },
        { price: basePrice - 4.5, flow: 90, type: 'buy' }
      ],
      timestamp: new Date().toISOString(),
      is_mock: true
    };
  }, []);

  useEffect(() => {
    if (useMock) {
      const interval = setInterval(() => {
        setData(getMockData(exchange));
        setStatus('connected (mock)');
      }, 3000);
      return () => clearInterval(interval);
    }

    let isMounted = true;
    let pollInterval;

    const pullData = async () => {
      try {
        const response = await fetch(`${API_URL}/api/v3/pulse?pair=${pair}&exchange=${exchange}`, {
            headers: {
                'Accept': 'application/json'
            }
        });
        if (!response.ok) throw new Error('API Error');
        const json = await response.json();
        
        if (isMounted) {
          // Adaptar el formato de la API v3.2 consolidada al frontend
          const adaptedData = {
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
          };
          setData(adaptedData);
          setStatus('connected (polling)');
        }
      } catch (err) {
        if (isMounted) {
          console.error("Error polling pulse:", err);
          setStatus('disconnected');
        }
      }
    };

    pullData();
    pollInterval = setInterval(pullData, 2000);

    return () => {
      isMounted = false;
      clearInterval(pollInterval);
    };
  }, [useMock, getMockData, pair, exchange]);

  return { data, status };
}
