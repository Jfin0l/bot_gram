import { useState, useEffect, useCallback } from 'react';

const API_BASE_URL = import.meta.env.VITE_API_URL || '';

export function useMarketStream(useMock = false, pair = 'USDT-COP') {
  const [data, setData] = useState(null);
  const [status, setStatus] = useState('disconnected');

  const getMockData = useCallback(() => {
    return {
      mpi: { score: Math.floor(Math.random() * 100), state: 'MOCK DATA' },
      volume_flow: {
        buy_pressure: Math.random() * 10000,
        sell_pressure: Math.random() * 10000,
        delta_surplus: (Math.random() * 2000) - 1000,
      },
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
        const response = await fetch(`${API_BASE_URL}/api/v3/pulse?pair=${pair}`, {
            headers: {
                'Accept': 'application/json'
            }
        });
        if (!response.ok) throw new Error('API Error');
        const json = await response.json();
        
        if (isMounted) {
          // Adaptar el formato de la API al formato esperado por el frontend v3.1 original
          const adaptedData = {
              mpi: json.mpi?.score ?? 0,
              state: json.mpi?.state,
              volume_flow: {
                  buy_pressure: json.flow?.rotated_buy ?? 0,
                  sell_pressure: json.flow?.rotated_sell ?? 0,
                  delta_surplus: json.flow?.delta_surplus ?? 0
              },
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
