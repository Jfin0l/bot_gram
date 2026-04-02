import { useState, useEffect, useCallback, useRef } from 'react';

/**
 * useMarketStream (v3.3)
 * Polling hook for both Pulse (general data) and Strategy (/spread logic).
 */
export function useMarketStream(useMock = false, currency = 'COP', exchange = 'Binance', targetSpread = 1.0, opCost = 0.5) {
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

  const pollTimerRef = useRef(null);

  const fetchAllData = useCallback(async () => {
    try {
      const pair = `USDT-${currency}`;
      const ex = exchange.toUpperCase();
      
      // 1. Fetch Pulse (General depth & Global stats)
      const pulseResponse = await fetch(`/api/v3/pulse?pair=${pair}&exchange=${ex}`);
      if (!pulseResponse.ok) throw new Error('Pulse check failed');
      const pulseJson = await pulseResponse.json();
      
      // Map Pulse to legacy state for other components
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

      // 2. Fetch Strategy (Specific /spread calculation)
      setIsLoadingStrategy(true);
      const strategyResponse = await fetch(
        `/api/v3/strategy?pair=${pair}&exchange=${ex}&target_spread=${targetSpread}&op_cost=${opCost}`
      );
      
      if (strategyResponse.ok) {
        const strategyJson = await strategyResponse.json();
        setStrategyData(strategyJson);
      }
      
      setStatus('stable');
      setError(null);
    } catch (err) {
      console.error("Market Stream Error:", err);
      setStatus('disconnected');
      setError(err.message);
    } finally {
      setIsLoadingStrategy(false);
    }
  }, [currency, exchange, targetSpread, opCost]);

  useEffect(() => {
    // Initial fetch
    fetchAllData();

    // Set up polling (1.5s)
    pollTimerRef.current = setInterval(fetchAllData, 1500);

    return () => {
      if (pollTimerRef.current) clearInterval(pollTimerRef.current);
    };
  }, [fetchAllData]);

  // Compatibility with old return signature if needed
  return { 
      data, 
      strategyData, 
      status, 
      error, 
      isLoadingStrategy,
      // Alias for pulse data to match older versions
      pulse: data 
  };
}
