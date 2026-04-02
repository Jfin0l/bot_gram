import React, { useState, useMemo } from 'react';
import { motion, AnimatePresence } from 'framer-motion';

const BenefitCalculator = ({ marketData = [] }) => {
  // 1. Component State
  const [exchange, setExchange] = useState('Bybit');
  const [currency, setCurrency] = useState('COP');
  const [amount, setAmount] = useState(1000000); // Default: 1M COP
  const [opCost, setOpCost] = useState(0.15); // Default: 0.15%
  const [targetType, setTargetType] = useState('percent'); // 'percent' or 'fixed'
  const [targetVal, setTargetVal] = useState(1.5); // Default: 1.5% profit
  const [multiplier, setMultiplier] = useState(1); // Churn multiplier (x1, x2, x5)

  // 2. Logic: Calculate Rows
  const tableRows = useMemo(() => {
    // Basic price from market or fixed
    const baseBuyPrice = marketData?.[0]?.buy_price || 4000; // Mock or actual
    
    // Calculate Target Row (Row 1)
    let targetPrice;
    if (targetType === 'percent') {
      targetPrice = baseBuyPrice * (1 + targetVal / 100);
    } else {
      targetPrice = targetVal; // Fixed price provided by user
    }

    const calculateProfit = (price) => {
      const gross = (price - baseBuyPrice) * (amount / baseBuyPrice);
      const costAmount = (amount * opCost) / 100;
      return (gross - costAmount) * multiplier;
    };

    const targetRow = {
      id: 'target',
      isTarget: true,
      price: targetPrice,
      buy: baseBuyPrice,
      spreadAbs: targetPrice - baseBuyPrice,
      spreadPct: ((targetPrice - baseBuyPrice) / baseBuyPrice) * 100,
      profit: calculateProfit(targetPrice),
      flow: 75, // Placeholder for target flow
    };

    // Market Rows (Simulated or from marketData)
    const marketRows = marketData.slice(0, 9).map((d, index) => {
      const price = d.price || baseBuyPrice + (index + 1) * 5;
      return {
        id: `market-${index}`,
        isTarget: false,
        price: price,
        buy: baseBuyPrice,
        spreadAbs: price - baseBuyPrice,
        spreadPct: ((price - baseBuyPrice) / baseBuyPrice) * 100,
        profit: calculateProfit(price),
        flow: Math.floor(Math.random() * 100), // Random activity for mock
      };
    });

    return [targetRow, ...marketRows];
  }, [marketData, amount, opCost, targetType, targetVal, multiplier]);

  return (
    <div className="flex flex-col gap-6 w-full lg:col-span-2 mt-12 animate-in fade-in slide-in-from-bottom-5 duration-1000">
      <h2 className="text-xs font-black uppercase text-gray-500 tracking-[0.3em] pl-1">Profit & Liquidity Strategy Analyzer</h2>
      
      {/* Configuration Header */}
      <div className="grid grid-cols-1 md:grid-cols-3 lg:grid-cols-6 gap-4 p-6 glass-card items-end border-white/10 bg-white/5">
        <div className="flex flex-col gap-2">
            <label className="text-[10px] font-black text-gray-400 uppercase tracking-widest">Exchange</label>
            <div className="flex bg-white/5 rounded-lg p-1 border border-white/10 shadow-inner">
                {['Binance', 'Bybit'].map(ex => (
                    <button 
                        key={ex}
                        onClick={() => setExchange(ex)}
                        className={`flex-1 py-1 px-3 text-[10px] font-black rounded-md transition-all uppercase tracking-tighter ${exchange === ex ? 'bg-premium-accent text-white shadow-[0_0_15px_rgba(59,130,246,0.3)]' : 'text-gray-600 hover:text-white'}`}
                    >
                        {ex}
                    </button>
                ))}
            </div>
        </div>

        <div className="flex flex-col gap-2 shadow-sm">
            <label className="text-[10px] font-black text-gray-400 uppercase tracking-widest">Currency / Amount</label>
            <div className="flex gap-2">
                <select 
                    value={currency} 
                    onChange={(e) => setCurrency(e.target.value)}
                    className="bg-white/5 border border-white/10 rounded-lg text-xs p-2 text-white outline-none focus:border-premium-accent transition-all cursor-pointer font-bold"
                >
                    <option value="COP" className="bg-[#131314]">COP</option>
                    <option value="VES" className="bg-[#131314]">VES</option>
                    <option value="ARS" className="bg-[#131314]">ARS</option>
                </select>
                <input 
                    type="number" 
                    value={amount}
                    onChange={(e) => setAmount(Number(e.target.value))}
                    className="bg-white/5 border border-white/10 rounded-lg text-xs p-2 flex-1 outline-none focus:border-premium-accent text-white font-mono placeholder:text-gray-700"
                    placeholder="Monto..."
                />
            </div>
        </div>

        <div className="flex flex-col gap-2">
            <label className="text-[10px] font-black text-gray-400 uppercase tracking-widest text-nowrap">Op. Cost (%)</label>
            <input 
                type="number" 
                step="0.01"
                value={opCost}
                onChange={(e) => setOpCost(Number(e.target.value))}
                className="bg-white/5 border border-white/10 rounded-lg text-xs p-2 outline-none focus:border-premium-accent text-white font-mono"
            />
        </div>

        <div className="flex flex-col gap-2">
            <label className="text-[10px] font-black text-gray-400 uppercase tracking-widest">Target Mode</label>
            <select 
                value={targetType} 
                onChange={(e) => setTargetType(e.target.value)}
                className="bg-white/5 border border-white/10 rounded-lg text-xs p-2 text-white outline-none focus:border-premium-accent transition-all cursor-pointer font-bold"
            >
                <option value="percent" className="bg-[#131314]">Desired % Profit</option>
                <option value="fixed" className="bg-[#131314]">Fixed Ad Price</option>
            </select>
        </div>

        <div className="flex flex-col gap-2">
            <label className="text-[10px] font-black text-gray-400 uppercase tracking-widest">Value</label>
            <input 
                type="number" 
                step="0.1"
                value={targetVal}
                onChange={(e) => setTargetVal(Number(e.target.value))}
                className="bg-white/5 border border-white/10 rounded-lg text-xs p-2 outline-none focus:border-premium-accent text-white font-mono"
            />
        </div>

        <div className="flex flex-col gap-2">
            <label className="text-[10px] font-black text-gray-400 uppercase tracking-widest">Churn (xN)</label>
            <div className="flex bg-white/5 rounded-lg p-1 border border-white/10 shadow-inner">
                {[1, 2, 5].map(m => (
                    <button 
                        key={m}
                        onClick={() => setMultiplier(m)}
                        className={`flex-1 py-1 px-3 text-[10px] font-black rounded-md transition-all uppercase tracking-tighter ${multiplier === m ? 'bg-premium-success text-white shadow-[0_0_15px_rgba(16,185,129,0.3)]' : 'text-gray-600 hover:text-white'}`}
                    >
                        x{m}
                    </button>
                ))}
            </div>
        </div>
      </div>

      {/* Analyzer Table */}
      <div className="glass-card overflow-hidden border-white/10 bg-white/3">
        <div className="overflow-x-auto">
          <table className="w-full text-left border-collapse">
            <thead className="bg-[#131314]/30">
              <tr className="border-b border-white/10">
                <th className="p-4 text-[9px] font-black text-gray-500 uppercase tracking-[0.25em]">Price Strategy Point</th>
                <th className="p-4 text-[9px] font-black text-gray-500 uppercase tracking-[0.25em]">Market Spread</th>
                <th className="p-4 text-[9px] font-black text-gray-500 uppercase tracking-[0.25em]">Net Potential (Accum)</th>
                <th className="p-4 text-[9px] font-black text-gray-500 uppercase tracking-[0.25em]">Activity Pulse</th>
                <th className="p-4 text-[9px] font-black text-gray-500 uppercase tracking-[0.25em]">Logic Status</th>
              </tr>
            </thead>
            <tbody>
              <AnimatePresence mode='popLayout'>
                {tableRows.map((row, idx) => (
                  <motion.tr 
                    key={row.id}
                    initial={{ opacity: 0, x: -5 }}
                    animate={{ opacity: 1, x: 0 }}
                    transition={{ delay: idx * 0.04 }}
                    className={`border-b border-white/5 transition-all duration-300 hover:bg-white/5 group ${row.isTarget ? 'bg-premium-accent/10 border-l-4 border-l-premium-accent z-10 relative' : ''}`}
                  >
                    <td className="p-4">
                      <div className="flex flex-col">
                        <span className={`text-base font-black tracking-tighter ${row.isTarget ? 'text-premium-accent scale-105 origin-left' : 'text-white'}`}>
                          {row.price.toLocaleString()} <span className="text-[10px] opacity-40">{currency}</span>
                        </span>
                        <span className={`text-[9px] font-bold uppercase tracking-tight ${row.isTarget ? 'text-premium-accent/80' : 'text-gray-600'}`}>
                          {row.isTarget ? '→ Your Optimized Position' : `Competitor Node #${idx}`}
                        </span>
                      </div>
                    </td>
                    <td className="p-4 font-mono">
                      <div className="flex flex-col">
                        <span className="text-xs text-white/50">+{row.spreadAbs.toFixed(2)} VAL</span>
                        <span className="text-[11px] text-premium-success font-black shadow-emerald-500/20 shadow-sm w-fit">+{row.spreadPct.toFixed(2)}%</span>
                      </div>
                    </td>
                    <td className="p-4">
                      <div className="flex flex-col">
                        <span className={`text-base font-black tracking-tighter ${row.profit >= 0 ? 'text-premium-success' : 'text-premium-danger'}`}>
                          {row.profit >= 0 ? '+' : ''}{row.profit.toLocaleString()} <span className="text-[10px] opacity-40">{currency}</span>
                        </span>
                        <span className="text-[9px] text-gray-600 font-bold uppercase tracking-tighter italic opacity-60">
                          Yield with {multiplier}x Churn
                        </span>
                      </div>
                    </td>
                    <td className="p-4">
                      <div className="flex items-center gap-3">
                        <div className="flex-1 h-1 bg-white/5 rounded-full overflow-hidden max-w-[80px]">
                           <motion.div 
                             className={`h-full ${row.flow > 70 ? 'bg-premium-success' : row.flow > 30 ? 'bg-premium-warning' : 'bg-premium-danger'}`}
                             initial={{ width: 0 }}
                             animate={{ width: `${row.flow}%` }}
                             transition={{ duration: 1.5, ease: "easeOut" }}
                           />
                        </div>
                        <span className="text-[9px] font-mono text-gray-600">{row.flow}%</span>
                      </div>
                    </td>
                    <td className="p-4">
                       {row.isTarget ? (
                         <div className="flex items-center gap-2">
                             <div className="w-1.5 h-1.5 rounded-full bg-premium-accent animate-pulse shadow-[0_0_8px_#3b82f6]" />
                             <span className="bg-premium-accent/20 text-premium-accent text-[8px] font-black px-2 py-1 rounded-sm border border-premium-accent/30 uppercase tracking-[0.2em]">
                               Prime Target
                             </span>
                         </div>
                       ) : row.flow > 70 ? (
                         <span className="bg-premium-success/20 text-premium-success text-[8px] font-black px-2 py-1 rounded-sm border border-premium-success/30 uppercase tracking-[0.2em]">
                           High Velocity
                         </span>
                       ) : (
                         <span className="bg-white/5 text-gray-600 text-[8px] font-black px-2 py-1 rounded-sm border border-white/5 uppercase tracking-[0.2em]">
                           Neutral Zone
                         </span>
                       )}
                    </td>
                  </motion.tr>
                ))}
              </AnimatePresence>
            </tbody>
          </table>
        </div>
      </div>

      {/* Decision Summary Footer */}
      <div className="flex flex-col md:flex-row justify-between items-start md:items-center gap-4 p-6 glass-card border-l-4 border-l-premium-success bg-emerald-500/5">
          <div className="flex flex-col">
            <span className="text-[10px] font-black text-premium-success uppercase tracking-[0.2em] mb-1">Tactical Outlook</span>
            <p className="text-xs text-gray-400 max-w-xl leading-relaxed">
                Basado en tu inversión de <span className="text-white font-bold">{amount.toLocaleString()} {currency}</span> con un churn de <span className="text-white font-bold">x{multiplier}</span>, 
                tu beneficio proyectado es de <span className="text-premium-success font-bold">{tableRows[0].profit.toLocaleString()} {currency}</span>. 
                El mercado muestra una concentración de liquidez en el rango <span className="text-white font-mono italic">#{tableRows.findIndex(r => r.flow > 70)}</span>.
            </p>
          </div>
          <button className="px-6 py-2 bg-premium-accent text-white text-[10px] font-black uppercase tracking-[0.3em] rounded-md shadow-[0_0_20px_rgba(59,130,246,0.3)] hover:scale-105 active:scale-95 transition-all">
            Lock Strategy
          </button>
      </div>
    </div>
  );
};

export default BenefitCalculator;
