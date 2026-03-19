import { useState, useEffect, useCallback, useRef } from 'react';
import ReconnectingWebSocket from 'reconnecting-websocket';

const API_BASE_URL = import.meta.env.VITE_API_URL || '';
// Convert to WS URL: If relative (empty), use current window location
const getWsUrl = () => {
  if (!API_BASE_URL) {
    const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    return `${protocol}//${window.location.host}`;
  }
  return API_BASE_URL.replace(/^http/, 'ws');
};
const WS_BASE_URL = getWsUrl();

export function useMarketStream(useMock = false) {
  const [data, setData] = useState(null);
  const [status, setStatus] = useState('disconnected');
  const wsRef = useRef(null);

  const getMockData = useCallback(() => {
    return {
      mpi: Math.floor(Math.random() * 100),
      volume_flow: {
        buy_pressure: Math.random() * 100,
        sell_pressure: Math.random() * 100,
        delta_surplus: (Math.random() * 200) - 100,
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

    const ws = new ReconnectingWebSocket(`${WS_BASE_URL}/api/v1/ws/market-stream`);
    wsRef.current = ws;

    ws.onopen = () => setStatus('connected');
    ws.onclose = () => setStatus('disconnected');
    ws.onmessage = (event) => {
      try {
        const payload = JSON.parse(event.data);
        setData(payload);
      } catch (err) {
        console.error('Error parsing WS message:', err);
      }
    };

    return () => {
      ws.close();
      wsRef.current = null;
    };
  }, [useMock, getMockData]);

  return { data, status };
}
