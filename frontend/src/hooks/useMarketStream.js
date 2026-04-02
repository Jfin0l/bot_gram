import { useState, useEffect, useCallback } from 'react';

// Configuración de API dinámica: Relativa para Producción/VPS, Absoluta para dev local
const API_URL = import.meta.env.VITE_API_URL || ""; 
const PULSE_ENDPOINT = `${API_URL}/api/v3/pulse`;

export function useMarketStream(useMock = false, pair = 'USDT-COP') {
  const [data, setData] = useState(null);
  const [status, setStatus] = useState('disconnected');

  const getMockData = useCallback(() => {
    return {
      mpi: { score: 75.5, state: 'BULLISH_STABILITY' },
      volume_flow: {
        buy_pressure: 85420.5,
        sell_pressure: 42310.2,
        delta_surplus: 43110.3,
      },
      walls: [
        { side: 'sell', price: 4250.5, volume: 15400, merchant: 'Wall_Hunter_01' },
      ],
      merchants: [
        { name: 'AlphaTrader', score: 95, class: 'BOT' },
        { name: 'Merchant_XP', score: 12, class: 'HUMAN' }
      ],
      market_depth: [
        { price: 4105.00, flow: 85 },
        { price: 4108.20, flow: 45 },
        { price: 4112.50, flow: 92 },
        { price: 4115.10, flow: 30 },
        { price: 4119.90, flow: 65 },
        { price: 4122.00, flow: 15 },
        { price: 4125.40, flow: 88 },
        { price: 4128.80, flow: 10 },
        { price: 4130.00, flow: 55 }
      ],
      timestamp: new Date().toISOString(),
      is_mock: true
    };
  }, []);

  useEffect(() => {
    if (useMock) {
      const interval = setInterval(() => {
        setData(getMockData());
        setStatus('connected (mock)');
      }, 3000);
      return () => clearInterval(interval);
    }

    let isMounted = true;
    let pollInterval;

    const pullData = async () => {
      try {
        const response = await fetch(`${API_URL}/api/v3/pulse?pair=${pair}`, {
            headers: {
                'Accept': 'application/json'
            }
        });
        if (!response.ok) throw new Error('API Error');
        const json = await response.json();
        
        if (isMounted) {
          // Adaptar el formato de la API al formato esperado por el frontend v3.1 original
          // Adaptar el formato de la API v3.2 consolidada al frontend
          const adaptedData = {
              mpi: json.mpi, // Mantenemos el objeto {score, state}
              volume_flow: {
                  buy_pressure: json.flow?.rotated_buy ?? 0,
                  sell_pressure: json.flow?.rotated_sell ?? 0,
                  delta_surplus: json.flow?.delta_surplus ?? 0
              },
              walls: json.walls || [],
              merchants: json.merchants || [],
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

    // Initial pull
    pullData();
    // Poll every 2 seconds (FastAPI RAM returns in <5ms)
    pollInterval = setInterval(pullData, 2000);

    return () => {
      isMounted = false;
      clearInterval(pollInterval);
    };
  }, [useMock, getMockData, pair]);

  return { data, status };
}
