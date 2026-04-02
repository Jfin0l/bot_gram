import React, { useState } from 'react';
import { useMarketStream } from './hooks/useMarketStream';
import MarketGauge from './components/MarketGauge';
import VolumeFlow from './components/VolumeFlow';
import DepthWalls from './components/DepthWalls';
import MerchantLeaderboard from './components/MerchantLeaderboard';
import BenefitCalculator from './components/BenefitCalculator';

function App() {
  const [useMock, setUseMock] = useState(false);
  const [exchange, setExchange] = useState('Binance');
  const [currency, setCurrency] = useState('COP');
  
  // Lifted state for Strategy
  const [amount, setAmount] = useState(1000000); 
  const [opCost, setOpCost] = useState(0.50); 
  const [targetType, setTargetType] = useState('percent'); 
  const [targetVal, setTargetVal] = useState(1.0); 
  const [multiplier, setMultiplier] = useState(1); 

  const { data, strategyData, status, isLoadingStrategy } = useMarketStream(
    useMock, 
    currency, 
    exchange, 
    targetVal, 
    opCost
  );

  const isConnected = status === 'stable';

  return (
    <div className="min-h-screen w-full bg-premium-dark text-white p-6 md:p-12 lg:p-20 font-sans tracking-tight">
      {/* Header section with Logo and Status */}
      <header className="flex flex-row justify-between items-center mb-16 gap-6">
        <div className="flex flex-col">
          <h1 className="text-4xl font-extrabold tracking-tighter mb-1">
            FastMoney <span className="gradient-text">P2P v3.3</span>
          </h1>
          <p className="text-gray-500 text-sm font-medium italic">Sistema Avanzado de Microestructura de Mercado</p>
        </div>
        
        <div className="flex flex-col items-end gap-3 translate-y-[-10px]">
          <div className="flex items-center gap-3 glass-card px-4 py-2 border-white/5 bg-white/5">
            <div className={`w-2 h-2 rounded-full ${isConnected ? 'bg-premium-success shadow-[0_0_8px_rgba(16,185,129,0.5)]' : 'bg-premium-danger animate-pulse'}`}></div>
            <span className="text-[10px] font-bold uppercase tracking-widest text-gray-400">Estado del Sistema: <span className={isConnected ? 'text-white' : 'text-premium-danger'}>{status.toUpperCase()}</span></span>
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
          <span className="text-[9px] text-gray-700 font-black uppercase tracking-widest text-right">FASTMONEY P2P MICROSTRUCTURE ENGINE v3.2.4</span>
      </footer>

      {/* Background Decorative Elements */}
      <div className="fixed top-[-10%] left-[-5%] w-[40%] h-[50%] bg-blue-600/5 blur-[120px] rounded-full -z-10 bg-blend-screen pointer-events-none"></div>
      <div className="fixed bottom-[-10%] right-[-5%] w-[40%] h-[50%] bg-purple-600/5 blur-[120px] rounded-full -z-10 bg-blend-overlay pointer-events-none"></div>
    </div>
  );
}

export default App;
