import React, { useState } from 'react';
import { useMarketStream, getStoredApiKey, API_KEY_STORAGE_KEY } from './hooks/useMarketStream';
import MarketGauge from './components/MarketGauge';
import VolumeFlow from './components/VolumeFlow';
import DepthWalls from './components/DepthWalls';
import MerchantLeaderboard from './components/MerchantLeaderboard';
import BenefitCalculator from './components/BenefitCalculator';

function App() {
  const [exchange, setExchange] = useState('Binance');
  const [currency, setCurrency] = useState('COP');
  const [apiKey, setApiKey] = useState(() => getStoredApiKey());
  const [apiKeyInput, setApiKeyInput] = useState(() => getStoredApiKey());
  const [showKeyModal, setShowKeyModal] = useState(false);
  
  // Lifted state for Strategy
  const [amount, setAmount] = useState(1000000); 
  const [opCost, setOpCost] = useState(0.50); 
  const [targetType, setTargetType] = useState('percent'); 
  const [targetVal, setTargetVal] = useState(1.0); 
  const [multiplier, setMultiplier] = useState(1); 

  const { data, strategyData, status, error, isLoadingStrategy, authRequired } = useMarketStream(
    currency, 
    exchange, 
    targetVal, 
    opCost,
    apiKey
  );

  const handleSaveApiKey = (e) => {
    e.preventDefault();
    const cleaned = apiKeyInput.trim();
    if (!cleaned) return;
    try {
      window.localStorage.setItem(API_KEY_STORAGE_KEY, cleaned);
    } catch {
      // ignore storage errors
    }
    setApiKey(cleaned);
    setShowKeyModal(false);
  };

  const isConnected = status === 'stable';
  const shouldShowModal = showKeyModal || authRequired;

  return (
    <div className="min-h-screen w-full bg-premium-dark text-white p-6 md:p-12 lg:p-20 font-sans tracking-tight">
      {/* Header section with Logo and Status */}
      <header className="flex flex-row justify-between items-center mb-16 gap-6">
        <div className="flex flex-col">
          <h1 className="text-4xl font-extrabold tracking-tighter mb-1">
            FastMoney <span className="gradient-text">P2P v5.0</span>
          </h1>
          <p className="text-gray-500 text-sm font-medium italic">Sistema Avanzado de Microestructura de Mercado</p>
        </div>
        
        <div className="flex flex-col items-end gap-3 translate-y-[-10px]">
          <div className="flex items-center gap-3">
            <button
              type="button"
              onClick={() => {
                setApiKeyInput(apiKey);
                setShowKeyModal(true);
              }}
              className="glass-card px-3 py-2 border-white/10 bg-white/5 hover:bg-white/10 transition text-[10px] font-bold uppercase tracking-widest text-gray-300"
            >
              🔑 API Key
            </button>
            <div className="flex items-center gap-3 glass-card px-4 py-2 border-white/5 bg-white/5">
              <div className={`w-2 h-2 rounded-full ${isConnected ? 'bg-premium-success shadow-[0_0_8px_rgba(16,185,129,0.5)]' : 'bg-premium-danger animate-pulse'}`}></div>
              <span className="text-[10px] font-bold uppercase tracking-widest text-gray-400">Estado del Sistema: <span className={isConnected ? 'text-white' : 'text-premium-danger'}>{status.toUpperCase()}</span></span>
            </div>
          </div>
          
          <div className="flex items-center gap-3">
            <span className="text-[9px] font-semibold text-gray-600 uppercase tracking-[0.2em]">Modo Inteligente (Live)</span>
            <div className="flex items-center gap-2">
                <span className="relative flex h-2 w-2">
                    <span className="animate-ping absolute inline-flex h-full w-full rounded-full bg-premium-accent opacity-75"></span>
                    <span className="relative inline-flex rounded-full h-2 w-2 bg-premium-accent"></span>
                </span>
                <span className="text-[8px] text-premium-accent font-black uppercase tracking-tighter">Sincronizado</span>
            </div>
          </div>
        </div>
      </header>

      {/* Main Analysis Section */}
      <main className="flex flex-col gap-12 animate-in fade-in slide-in-from-bottom-5 duration-700">
        
        {/* Full-width Calculator Section (UP TOP) */}
        <div className="w-full">
            <BenefitCalculator 
              strategyData={strategyData}
              isLoadingStrategy={isLoadingStrategy}
              exchange={exchange}
              onExchangeChange={setExchange}
              currency={currency}
              onCurrencyChange={setCurrency}
              amount={amount}
              setAmount={setAmount}
              opCost={opCost}
              setOpCost={setOpCost}
              targetType={targetType}
              setTargetType={setTargetType}
              targetVal={targetVal}
              setTargetVal={setTargetVal}
              multiplier={multiplier}
              setMultiplier={setMultiplier}
            />
        </div>

        <div className="grid grid-cols-1 lg:grid-cols-2 gap-8 lg:gap-12">
            {/* Left Column: Metrics and Walls */}
            <div className="flex flex-col gap-10">
            <div className="flex flex-col">
                <h2 className="text-xs font-black uppercase text-gray-500 tracking-[0.3em] mb-4">Pulso de Inteligencia</h2>
                <MarketGauge mpi={data?.mpi?.score} />
            </div>
            
            <div className="flex flex-col">
                <h2 className="text-xs font-black uppercase text-gray-500 tracking-[0.3em] mb-4">Distribución de Liquidez</h2>
                <DepthWalls walls={data?.walls} />
            </div>
            </div>

            {/* Right Column: Flow and Participants */}
            <div className="flex flex-col gap-10">
            <div className="flex flex-col">
                <h2 className="text-xs font-black uppercase text-gray-500 tracking-[0.3em] mb-4">Rotación de Mercado</h2>
                <VolumeFlow 
                buy_pressure={data?.volume_flow?.buy_pressure} 
                sell_pressure={data?.volume_flow?.sell_pressure} 
                delta_surplus={data?.volume_flow?.delta_surplus} 
                />
            </div>

            <div className="flex flex-col">
                <h2 className="text-xs font-black uppercase text-gray-500 tracking-[0.3em] mb-4">Análisis de Participantes</h2>
                <MerchantLeaderboard merchants={data?.merchants} />
            </div>
            </div>
        </div>

      </main>

      {/* System Metadata Footer */}
      <footer className="mt-16 w-full flex justify-between items-center border-t border-white/5 pt-8 overflow-hidden">
          <div className="flex items-center gap-8">
              <div className="flex flex-col">
                <span className="text-[10px] text-gray-600 uppercase font-black tracking-tight mb-1">Última Muestra</span>
                <span className="text-[11px] font-mono text-white/40">{data?.timestamp ? new Date(data.timestamp).toLocaleTimeString() : 'SIN DATOS'}</span>
              </div>
              <div className="flex flex-col">
                <span className="text-[10px] text-gray-600 uppercase font-black tracking-tight mb-1">Nodo de Origen</span>
                <span className="text-[11px] font-mono text-white/40">VPS_DIGITAL_OCEAN_147</span>
              </div>
          </div>
          <span className="text-[9px] text-gray-700 font-black uppercase tracking-widest text-right">FASTMONEY P2P MICROSTRUCTURE ENGINE v5.0</span>
      </footer>

      {/* API Key Auth Modal */}
      {shouldShowModal && (
        <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/75 backdrop-blur-sm p-4">
          <div className="w-full max-w-md rounded-2xl border border-white/10 bg-zinc-900 p-6 shadow-2xl">
            <h2 className="text-lg font-bold text-white mb-2">🔐 Acceso Beta — X-API-Key</h2>
            <p className="text-xs text-gray-400 mb-4">
              Ingresa tu clave de acceso para conectar el dashboard con la API de FastMoney. Se guardará localmente en este navegador.
            </p>
            {error && (
              <p className="text-xs text-red-400 bg-red-500/10 border border-red-500/20 rounded-lg px-3 py-2 mb-4">
                {error}
              </p>
            )}
            <form onSubmit={handleSaveApiKey} className="flex flex-col gap-3">
              <input
                type="password"
                value={apiKeyInput}
                onChange={(e) => setApiKeyInput(e.target.value)}
                placeholder="Pega tu X-API-Key..."
                autoFocus
                className="w-full rounded-lg border border-white/15 bg-black/40 px-3 py-2 text-sm text-white placeholder-gray-500 focus:border-blue-500 focus:outline-none"
              />
              <div className="flex justify-end gap-2 mt-2">
                {!authRequired && (
                  <button
                    type="button"
                    onClick={() => setShowKeyModal(false)}
                    className="rounded-lg border border-white/10 px-4 py-2 text-xs font-semibold text-gray-300 hover:bg-white/5"
                  >
                    Cancelar
                  </button>
                )}
                <button
                  type="submit"
                  className="rounded-lg bg-blue-600 px-4 py-2 text-xs font-bold text-white hover:bg-blue-500"
                >
                  Guardar y Conectar
                </button>
              </div>
            </form>
          </div>
        </div>
      )}

      {/* Background Decorative Elements */}
      <div className="fixed top-[-10%] left-[-5%] w-[40%] h-[50%] bg-blue-600/5 blur-[120px] rounded-full -z-10 bg-blend-screen pointer-events-none"></div>
      <div className="fixed bottom-[-10%] right-[-5%] w-[40%] h-[50%] bg-purple-600/5 blur-[120px] rounded-full -z-10 bg-blend-overlay pointer-events-none"></div>
    </div>
  );
}

export default App;
