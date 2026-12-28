import { useState, useEffect, useCallback, useRef } from 'react';

/**
 * useMarketStream (v5.0 Beta Security)
 * Polling hook for both Pulse (general data) and Strategy (/spread logic).
 * Sends X-API-Key from VITE_API_KEY or localStorage ('fastmoney_api_key').
 */
const API_URL = import.meta.env.VITE_API_URL || "";
const ENV_API_KEY = (import.meta.env.VITE_API_KEY || "").trim();
export const API_KEY_STORAGE_KEY = "fastmoney_api_key";

export function consumeUrlToken() {
  try {
    if (typeof window === 'undefined' || !window.location) return "";
    const params = new URLSearchParams(window.location.search);
    const urlToken = (params.get('token') || "").trim();
    if (!urlToken) return "";

    try {
      window.localStorage.setItem(API_KEY_STORAGE_KEY, urlToken);
    } catch {
      // ignore storage errors
    }

    params.delete('token');
    const remaining = params.toString();
    const cleanUrl = `${window.location.pathname}${remaining ? `?${remaining}` : ""}${window.location.hash || ""}`;
    if (window.history && typeof window.history.replaceState === 'function') {
      window.history.replaceState({}, document.title, cleanUrl);
    }
    return urlToken;
  } catch {
    return "";
  }
}

export function getStoredApiKey() {
  const urlToken = consumeUrlToken();
  if (urlToken) return urlToken;
  try {
    const stored = (window.localStorage.getItem(API_KEY_STORAGE_KEY) || "").trim();
    if (stored) return stored;
  } catch {
    // ignore storage errors
  }
  return ENV_API_KEY;
}

export function useMarketStream(
  currency = 'COP',
  exchange = 'Binance',
  targetSpread = 1.0,
  opCost = 0.5,
  explicitApiKey = null
) {
  const [data, setData] = useState({
    buy_depth: [],
    market_depth: [],
    mpi: { score: 0, state: 'LOADING' },
    volume_flow: { buy_pressure: 0, sell_pressure: 0, delta_surplus: 0 },
    walls: [],
    merchants: []
  });
  const [strategyData, setStrategyData] = useState(null);
  const [status, setStatus] = useState('connecting');
  const [isLoadingStrategy, setIsLoadingStrategy] = useState(false);
  const [error, setError] = useState(null);
  const [authRequired, setAuthRequired] = useState(() => !getStoredApiKey());

  const pollTimerRef = useRef(null);
  const activeApiKey = (explicitApiKey !== null ? explicitApiKey : getStoredApiKey()).trim();

  const fetchAllData = useCallback(async () => {
    if (!activeApiKey) {
      setAuthRequired(true);
      setStatus('unauthorized');
      setError('Se requiere una X-API-Key válida para conectar con el backend.');
      return;
    }

    const authHeaders = { 'X-API-Key': activeApiKey };

    try {
      const pair = `USDT-${currency}`;
      const ex = exchange.toUpperCase();

      // 1. Fetch Pulse
      const pulseResponse = await fetch(`${API_URL}/api/v3/pulse?pair=${pair}&exchange=${ex}`, {
        headers: authHeaders
      });

      if (pulseResponse.status === 401 || pulseResponse.status === 403) {
        setAuthRequired(true);
        setStatus('unauthorized');
        setError('API Key inválida o rechazada por el servidor (401/403).');
        return;
      }
      if (pulseResponse.status === 429) {
        setStatus('rate_limited');
        setError('Límite de peticiones excedido (429). Reintentando...');
        return;
      }
      if (!pulseResponse.ok) throw new Error(`Pulse API Error: ${pulseResponse.status}`);
      const pulseJson = await pulseResponse.json();

      setAuthRequired(false);
      setData({
        mpi: pulseJson.mpi || { score: 0, state: 'UNKNOWN' },
        volume_flow: {
          buy_pressure: pulseJson.flow?.rotated_buy ?? 0,
          sell_pressure: pulseJson.flow?.rotated_sell ?? 0,
          delta_surplus: pulseJson.flow?.delta_surplus ?? 0
        },
        walls: pulseJson.walls || [],
        merchants: pulseJson.merchants || [],
        market_depth: pulseJson.market_depth || [],
        buy_depth: pulseJson.buy_depth || [],
        timestamp: pulseJson.ts_utc
      });

      // 2. Fetch Strategy
      setIsLoadingStrategy(true);
      const strategyUrl = `${API_URL}/api/v3/strategy?pair=${pair}&exchange=${ex}&target_spread=${targetSpread}&op_cost=${opCost}`;
      const strategyResponse = await fetch(strategyUrl, {
        headers: authHeaders
      });

      if (strategyResponse.status === 401 || strategyResponse.status === 403) {
        setAuthRequired(true);
        setStatus('unauthorized');
        setError('API Key inválida para /api/v3/strategy.');
        return;
      }
      if (!strategyResponse.ok) {
        const errText = await strategyResponse.text();
        console.error("Strategy Fetch Failed:", errText);
        setStrategyData({ status: 'error', message: `Server error ${strategyResponse.status}` });
      } else {
        const strategyJson = await strategyResponse.json();
        setStrategyData(strategyJson);
      }

      setStatus('stable');
      setError(null);
    } catch (err) {
      console.error("Market Stream Error:", err);
      setStatus('disconnected');
      setError(err.message);
      setStrategyData({ status: 'error', message: err.message });
    } finally {
      setIsLoadingStrategy(false);
    }
  }, [currency, exchange, targetSpread, opCost, activeApiKey]);

  useEffect(() => {
    fetchAllData();

    if (!activeApiKey) {
      return undefined;
    }

    pollTimerRef.current = setInterval(fetchAllData, 1500);

    return () => {
      if (pollTimerRef.current) clearInterval(pollTimerRef.current);
    };
  }, [fetchAllData, activeApiKey]);

  return {
    data,
    strategyData,
    status,
    error,
    isLoadingStrategy,
    authRequired,
    pulse: data
  };
}
