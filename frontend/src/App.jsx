import React, { useState } from 'react';
import { useMarketStream } from './hooks/useMarketStream';
import MarketGauge from './components/MarketGauge';
import VolumeFlow from './components/VolumeFlow';
import DepthWalls from './components/DepthWalls';
import MerchantLeaderboard from './components/MerchantLeaderboard';
import BenefitCalculator from './components/BenefitCalculator';

function App() {
  const [useMock, setUseMock] = useState(false);
  const { data, status } = useMarketStream(useMock);

  return (
    <div className="min-h-screen w-full bg-premium-dark text-white p-6 md:p-12 lg:p-20 font-sans tracking-tight">
      {/* Header section with Logo and Status */}
      <header className="flex flex-row justify-between items-center mb-16 gap-6">
        <div className="flex flex-col">
          <h1 className="text-4xl font-extrabold tracking-tighter mb-1">
            FastMoney <span className="gradient-text">P2P v3.2</span>
          </h1>
          <p className="text-gray-500 text-sm font-medium italic">Advanced Market Microstructure Portal</p>
        </div>
        
        <div className="flex flex-col items-end gap-3 translate-y-[-10px]">
          <div className="flex items-center gap-3 glass-card px-4 py-2 border-white/5 bg-white/5">
            <div className={`w-2 h-2 rounded-full ${status === 'connected (polling)' ? 'bg-premium-success shadow-[0_0_8px_rgba(16,185,129,0.5)]' : 'bg-premium-danger animate-pulse'}`}></div>
            <span className="text-[10px] font-bold uppercase tracking-widest text-gray-400">System Status: <span className={status === 'connected (polling)' || status === 'connected (mock)' ? 'text-white' : 'text-premium-danger'}>{status}</span></span>
          </div>
          
          <div className="flex items-center gap-3">
            <span className="text-[9px] font-semibold text-gray-600 uppercase tracking-[0.2em]">Mock Data Mode</span>
            <button 
              onClick={() => setUseMock(!useMock)}
              className={`relative inline-flex h-4 w-9 items-center rounded-full transition-colors duration-300 focus:outline-none ${useMock ? 'bg-premium-accent' : 'bg-white/10'}`}
            >
              <span className={`inline-block h-3 w-3 transform rounded-full bg-white transition-transform duration-300 ${useMock ? 'translate-x-5' : 'translate-x-1'}`} />
            </button>
          </div>
        </div>
      </header>

      {/* Main Analysis Section */}
      <main className="grid grid-cols-1 lg:grid-cols-2 gap-8 lg:gap-12 animate-in fade-in slide-in-from-bottom-5 duration-700">
        
        {/* Left Column: Metrics and Walls */}
        <div className="flex flex-col gap-10">
          <div className="flex flex-col">
            <h2 className="text-xs font-black uppercase text-gray-500 tracking-[0.3em] mb-4">Real-time Intelligence</h2>
            <MarketGauge mpi={data?.mpi?.score} />
          </div>
          
          <div className="flex flex-col">
            <h2 className="text-xs font-black uppercase text-gray-500 tracking-[0.3em] mb-4">Liquidity Distribution</h2>
            <DepthWalls walls={data?.walls} />
          </div>
        </div>

        {/* Right Column: Flow and Participants */}
        <div className="flex flex-col gap-10">
          <div className="flex flex-col">
            <h2 className="text-xs font-black uppercase text-gray-500 tracking-[0.3em] mb-4">Market Rotation</h2>
            <VolumeFlow 
              buy_pressure={data?.volume_flow?.buy_pressure} 
              sell_pressure={data?.volume_flow?.sell_pressure} 
              delta_surplus={data?.volume_flow?.delta_surplus} 
            />
          </div>

          <div className="flex flex-col">
            <h2 className="text-xs font-black uppercase text-gray-500 tracking-[0.3em] mb-4">Participant Analysis</h2>
            <MerchantLeaderboard merchants={data?.merchants} />
          </div>
        </div>

        {/* Full-width Calculator Section */}
        <BenefitCalculator marketData={data?.market_depth} />

      </main>

      {/* System Metadata Footer */}
      <footer className="mt-16 w-full flex justify-between items-center border-t border-white/5 pt-8">
          <div className="flex items-center gap-8">
              <div className="flex flex-col">
                <span className="text-[10px] text-gray-600 uppercase font-bold tracking-tight mb-1">Last Sample</span>
                <span className="text-[11px] font-mono text-white/40">{data?.timestamp ? new Date(data.timestamp).toLocaleTimeString() : 'N/A'}</span>
              </div>
              <div className="flex flex-col">
                <span className="text-[10px] text-gray-600 uppercase font-bold tracking-tight mb-1">Source Node</span>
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
