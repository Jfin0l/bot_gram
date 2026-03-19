import React, { useState } from 'react';
import { useMarketStream } from './hooks/useMarketStream';
import MarketGauge from './components/MarketGauge';
import VolumeFlow from './components/VolumeFlow';

function App() {
  const [useMock, setUseMock] = useState(false);
  const { data, status } = useMarketStream(useMock);

  return (
    <div className="min-h-screen w-full bg-premium-dark text-white p-6 md:p-12 lg:p-20 font-sans tracking-tight">
      {/* Header section with Logo and Status */}
      <header className="flex flex-col md:flex-row justify-between items-start md:items-center mb-16 gap-6">
        <div className="flex flex-col">
          <h1 className="text-4xl font-extrabold tracking-tighter mb-1">
            FastMoney <span className="gradient-text">P2P v3.1</span>
          </h1>
          <p className="text-gray-500 text-sm font-medium">Real-time Trading Intelligence Portal</p>
        </div>
        
        <div className="flex flex-col items-end gap-3">
          <div className="flex items-center gap-3 glass-card px-4 py-2 border-white/5 bg-white/5">
            <div className={`w-2 h-2 rounded-full ${status === 'connected' ? 'bg-premium-success animate-pulse' : 'bg-premium-danger animate-pulse'}`}></div>
            <span className="text-[10px] font-bold uppercase tracking-widest text-gray-400">System Status: <span className={status === 'connected' || status === 'connected (mock)' ? 'text-white' : 'text-premium-danger'}>{status}</span></span>
          </div>
          
          <div className="flex items-center gap-3">
            <span className="text-xs font-semibold text-gray-500 uppercase tracking-widest">Mock Data Mode</span>
            <button 
              onClick={() => setUseMock(!useMock)}
              className={`relative inline-flex h-6 w-11 items-center rounded-full transition-colors duration-300 focus:outline-none focus:ring-2 focus:ring-premium-accent focus:ring-offset-2 focus:ring-offset-premium-dark ${useMock ? 'bg-premium-accent' : 'bg-white/10'}`}
            >
              <span className={`inline-block h-4 w-4 transform rounded-full bg-white transition-transform duration-300 ${useMock ? 'translate-x-6' : 'translate-x-1'}`} />
            </button>
          </div>
        </div>
      </header>

      {/* Main Analysis Section */}
      <main className="grid grid-cols-1 lg:grid-cols-2 gap-8 lg:gap-12 animate-in fade-in slide-in-from-bottom-5 duration-700">
        
        <div className="flex flex-col gap-8">
          <div className="flex flex-col">
          <h2 className="text-sm font-black uppercase text-gray-500 tracking-[0.2em] mb-4">Market Snapshot</h2>
          <MarketGauge mpi={data?.mpi} />
          </div>
          <div className="p-6 glass-card bg-white/2 border-white/5 group hover:bg-white/5 transition-all duration-300">
            <h4 className="text-xs font-bold text-gray-400 mb-2 tracking-widest uppercase">System Metadata</h4>
            <div className="grid grid-cols-2 gap-4">
              <div className="flex flex-col">
                <span className="text-[10px] text-gray-600 uppercase font-bold tracking-tight mb-1">Last Sample</span>
                <span className="text-sm font-mono text-white/60">{data?.timestamp ? new Date(data.timestamp).toLocaleTimeString() : 'N/A'}</span>
              </div>
              <div className="flex flex-col">
                <span className="text-[10px] text-gray-600 uppercase font-bold tracking-tight mb-1">Source Node</span>
                <span className="text-sm font-mono text-white/60">VPS_147_182</span>
              </div>
            </div>
          </div>
        </div>

        <div className="flex flex-col">
          <h2 className="text-sm font-black uppercase text-gray-500 tracking-[0.2em] mb-4">Liquidity Flow</h2>
          <VolumeFlow 
            buy_pressure={data?.volume_flow?.buy_pressure} 
            sell_pressure={data?.volume_flow?.sell_pressure} 
            delta_surplus={data?.volume_flow?.delta_surplus} 
          />
        </div>

      </main>

      {/* Background Decorative Elements */}
      <div className="fixed top-[-10%] left-[-5%] w-[40%] h-[50%] bg-blue-600/10 blur-[120px] rounded-full -z-10 animate-pulse"></div>
      <div className="fixed bottom-[-10%] right-[-5%] w-[40%] h-[50%] bg-purple-600/5 blur-[120px] rounded-full -z-10 animate-pulse delay-1000"></div>

    </div>
  );
}

export default App;
