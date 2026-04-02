import React, { useState, useMemo } from 'react';
import { motion, AnimatePresence } from 'framer-motion';

const BenefitCalculator = ({ marketData = [], buyData = [], exchange, onExchangeChange, currency, onCurrencyChange }) => {
  // 1. Estado del Componente (Persistente vía props donde sea posible)
  const [amount, setAmount] = useState(100000); // Capital Inicial
  const [opCost, setOpCost] = useState(0.15); // Comisión %
  const [targetType, setTargetType] = useState('percent'); // % o Fijo
  const [targetVal, setTargetVal] = useState(1.2); 
  const [multiplier, setMultiplier] = useState(1); 

  // 2. Lógica: Calcular Filas
  const tableRows = useMemo(() => {
    // 2.1 Definir Precio Base (Buy) según Moneda
    const getBasePrice = () => {
      if (buyData && buyData.length > 0) return buyData[0].price;
      const defaults = { 'COP': 3820.5, 'VES': 38.2, 'ARS': 1045.0, 'CLP': 955.0 };
      const base = defaults[currency] || 3820.5;
      return exchange === 'Bybit' ? base * 1.008 : base; // Bybit suele ser ligeramente más caro
    };

    const baseBuyPrice = getBasePrice();
    
    // 2.2 Calcular Fila Objetivo (Venta)
    let mySellPrice;
    if (targetType === 'percent') {
      mySellPrice = baseBuyPrice * (1 + targetVal / 100);
    } else {
      mySellPrice = targetVal;
    }

    const calculateProfit = (sellPrice) => {
      const gross = (sellPrice - baseBuyPrice) * (amount / baseBuyPrice);
      const costAmount = (amount * opCost) / 100;
      return (gross - costAmount) * multiplier;
    };

    const targetRow = {
      id: 'target',
      isTarget: true,
      sellPrice: mySellPrice,
      buyPrice: baseBuyPrice,
      spreadAbs: mySellPrice - baseBuyPrice,
      spreadPct: ((mySellPrice - baseBuyPrice) / baseBuyPrice) * 100,
      profit: calculateProfit(mySellPrice),
      flow: 75,
    };

    // 2.3 Generar Mercado Competidor
    const sourceData = marketData && marketData.length > 0 ? marketData : Array.from({ length: 9 });
    const spreadStep = baseBuyPrice * 0.0008; // Incremento dinámico según moneda
    
    const marketRows = sourceData.slice(0, 9).map((d, index) => {
      const sellPrice = d?.price || (baseBuyPrice + spreadStep + (index * spreadStep * 0.8)); 
      return {
        id: `market-${index}`,
        isTarget: false,
        sellPrice: sellPrice,
        buyPrice: baseBuyPrice,
        spreadAbs: sellPrice - baseBuyPrice,
        spreadPct: ((sellPrice - baseBuyPrice) / baseBuyPrice) * 100,
        profit: calculateProfit(sellPrice),
        flow: d?.flow || Math.floor(Math.random() * 60) + 10,
      };
    });

    return [targetRow, ...marketRows].sort((a, b) => a.sellPrice - b.sellPrice);
  }, [marketData, buyData, amount, opCost, targetType, targetVal, multiplier, exchange, currency]);

  const targetRank = tableRows.findIndex(r => r.isTarget) + 1;

  const handleExecute = () => {
    alert("🚀 Característica en desarrollo: Esta función estará disponible en la próxima actualización.");
  };

  return (
    <div className="flex flex-col gap-6 w-full lg:col-span-2 mb-12 animate-in fade-in slide-in-from-top-5 duration-1000">
      <div className="flex items-center justify-between px-1">
        <h2 className="text-xs font-black uppercase text-gray-500 tracking-[0.3em]">Planificador de Arbitraje Estructural</h2>
        <div className="flex items-center gap-2 bg-premium-accent/10 px-3 py-1 rounded border border-premium-accent/20">
            <span className="text-[10px] font-bold text-premium-accent uppercase tracking-wider">Ranking Estimado: POS #{targetRank}</span>
        </div>
      </div>
      
      {/* Panel de Configuración - Optimizado Grid */}
      <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-12 gap-5 p-6 glass-card items-end border-white/10 bg-[#131314]/40 shadow-2xl">
        
        {/* Platarforma - Span 2 */}
        <div className="flex flex-col gap-2.5 lg:col-span-2">
            <label className="text-[9px] font-black text-gray-500 uppercase tracking-widest">Plataforma</label>
            <div className="flex bg-black/40 rounded-lg p-1 border border-white/5">
                {['Binance', 'Bybit'].map(ex => (
                    <button 
                        key={ex}
                        onClick={() => onExchangeChange(ex)}
                        className={`flex-1 py-1.5 px-2 text-[10px] font-black rounded-md transition-all uppercase tracking-tighter ${exchange === ex ? 'bg-premium-accent text-white shadow-lg' : 'text-gray-600 hover:text-white'}`}
                    >
                        {ex}
                    </button>
                ))}
            </div>
        </div>

        {/* Amount Box - REDUCED to Span 3 */}
        <div className="flex flex-col gap-2.5 lg:col-span-3">
            <label className="text-[9px] font-black text-gray-500 uppercase tracking-widest">Mercado y Capital</label>
            <div className="flex gap-2">
                <select 
                    value={currency} 
                    onChange={(e) => onCurrencyChange(e.target.value)}
                    className="bg-black/40 border border-white/10 rounded-lg text-[11px] px-2 py-2 text-white outline-none focus:border-premium-accent font-bold cursor-pointer"
                >
                    {['COP', 'VES', 'ARS', 'CLP'].map(curr => (
                        <option key={curr} value={curr} className="bg-[#131314]">{curr}</option>
                    ))}
                </select>
                <input 
                    type="number" 
                    value={amount}
                    onChange={(e) => setAmount(Number(e.target.value))}
                    className="bg-black/40 border border-white/10 rounded-lg text-xs px-3 py-2 flex-1 outline-none focus:border-premium-accent text-white font-mono placeholder:text-gray-700"
                    placeholder="Monto..."
                />
            </div>
        </div>

        {/* OP Cost - Span 2 */}
        <div className="flex flex-col gap-2.5 lg:col-span-2">
            <label className="text-[9px] font-black text-gray-500 uppercase tracking-widest">Comisión (%)</label>
            <input 
                type="number" 
                step="0.01"
                value={opCost}
                onChange={(e) => setOpCost(Number(e.target.value))}
                className="bg-black/40 border border-white/10 rounded-lg text-xs px-4 py-2 outline-none focus:border-premium-accent text-white font-mono"
            />
        </div>

        {/* Target Strategy - Col Span 5 */}
        <div className="flex flex-col gap-2.5 lg:col-span-5">
            <label className="text-[9px] font-black text-gray-500 uppercase tracking-widest">Objetivo de Venta (Spread / Precio Fijo)</label>
            <div className="flex gap-2">
                <select 
                    value={targetType} 
                    onChange={(e) => setTargetType(e.target.value)}
                    className="bg-black/40 border border-white/10 rounded-lg text-xs px-3 py-2 text-white outline-none focus:border-premium-accent font-bold cursor-pointer"
                >
                    <option value="percent">% Spread</option>
                    <option value="fixed">Precio Fijo</option>
                </select>
                <input 
                    type="number" 
                    step="0.1"
                    value={targetVal}
                    onChange={(e) => setTargetVal(Number(e.target.value))}
                    className="bg-black/40 border border-white/10 rounded-lg text-xs px-4 py-2 flex-1 outline-none focus:border-premium-accent text-white font-mono"
                />
                <div className="flex bg-black/40 rounded-lg p-0.5 border border-white/5">
                    {[1, 2, 5].map(m => (
                        <button 
                            key={m}
                            onClick={() => setMultiplier(m)}
                            className={`w-8 h-8 text-[9px] font-black rounded-md transition-all uppercase ${multiplier === m ? 'bg-premium-success text-white shadow-md' : 'text-gray-600 hover:text-white'}`}
                        >
                            x{m}
                        </button>
                    ))}
                </div>
            </div>
        </div>
      </div>

      {/* Tabla de Análisis */}
      <div className="glass-card overflow-hidden border-white/10 bg-white/3 shadow-xl">
        <div className="overflow-x-auto">
          <table className="w-full text-left border-collapse">
            <thead className="bg-[#131314]/80">
              <tr className="border-b border-white/10">
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em] text-center">Rango</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Costo Compra (Buy)</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Diferencial (%)</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Oferta Venta (Sell)</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Net Profit</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Pulso Fluidez</th>
              </tr>
            </thead>
            <tbody>
              <AnimatePresence mode='popLayout'>
                {tableRows.map((row, idx) => (
                  <motion.tr 
                    key={row.id}
                    initial={{ opacity: 0, y: 10 }}
                    animate={{ opacity: 1, y: 0 }}
                    transition={{ delay: idx * 0.04 }}
                    className={`border-b border-white/5 transition-all duration-300 hover:bg-white/5 group ${row.isTarget ? 'bg-premium-accent/15 border-l-4 border-l-premium-accent bg-premium-accent/5' : ''}`}
                  >
                    <td className="p-5 text-center">
                        <span className={`text-[11px] font-black font-mono ${row.isTarget ? 'text-premium-accent' : 'text-gray-700'}`}>
                            #{idx + 1}
                        </span>
                    </td>

                    <td className="p-5">
                      <div className="flex flex-col">
                        <span className="text-sm font-bold text-gray-400 font-mono">
                          {row.buyPrice.toLocaleString(undefined, { minimumFractionDigits: 1 })}
                        </span>
                        <span className="text-[8px] font-black text-gray-600 uppercase">Input Base</span>
                      </div>
                    </td>

                    <td className="p-5">
                      <div className="flex flex-col">
                        <span className={`text-xs font-black ${row.spreadPct > 1 ? 'text-premium-success' : 'text-premium-warning'}`}>
                            +{row.spreadAbs.toFixed(2)} DIF
                        </span>
                        <span className="text-[10px] text-white/40 font-mono">+{row.spreadPct.toFixed(2)}% Spread</span>
                      </div>
                    </td>

                    <td className="p-5">
                      <div className="flex flex-col">
                        <span className={`text-base font-black tracking-tighter ${row.isTarget ? 'text-premium-accent animate-pulse' : 'text-white'}`}>
                          {row.sellPrice.toLocaleString(undefined, { minimumFractionDigits: 1 })} <span className="text-[10px] opacity-40">{currency}</span>
                        </span>
                        <span className={`text-[8px] font-black uppercase tracking-tight ${row.isTarget ? 'text-premium-accent' : 'text-gray-600'}`}>
                          {row.isTarget ? 'ESTRATEGIA ACTIVA' : `NODO COMPETIDOR`}
                        </span>
                      </div>
                    </td>

                    <td className="p-5">
                      <div className="flex flex-col">
                        <span className={`text-base font-black tracking-tighter ${row.profit >= 0 ? 'text-premium-success' : 'text-premium-danger'}`}>
                          {row.profit >= 0 ? '+' : ''}{row.profit.toLocaleString(undefined, { maximumFractionDigits: 0 })}
                        </span>
                        <span className="text-[8px] text-gray-600 font-black uppercase tracking-tighter italic">
                           Neto Acumulado
                        </span>
                      </div>
                    </td>

                    <td className="p-5">
                      <div className="flex items-center gap-2.5 font-mono text-[10px] text-gray-600">
                        <div className="w-10 h-1.5 bg-white/5 rounded-full overflow-hidden">
                           <motion.div 
                             className={`h-full ${row.flow > 70 ? 'bg-premium-success shadow-[0_0_6px_rgba(16,185,129,0.4)]' : row.flow > 30 ? 'bg-premium-warning' : 'bg-premium-danger'}`}
                             initial={{ width: 0 }}
                             animate={{ width: `${row.flow}%` }}
                             transition={{ duration: 1.2 }}
                           />
                        </div>
                        {row.flow}%
                      </div>
                    </td>
                  </motion.tr>
                ))}
              </AnimatePresence>
            </tbody>
          </table>
        </div>
      </div>

      {/* Resumen Táctico */}
      <div className="grid grid-cols-1 md:grid-cols-3 gap-6 p-6 glass-card border-l-4 border-l-premium-success bg-gradient-to-r from-emerald-500/5 to-transparent">
          <div className="md:col-span-2 flex flex-col gap-2">
            <span className="text-[10px] font-black text-premium-success uppercase tracking-[0.2em]">Estimación de Rendimiento</span>
            <p className="text-xs text-gray-500 leading-relaxed">
                Procesando <span className="text-white font-bold">{amount.toLocaleString()} {currency}</span> en <span className="text-premium-accent font-bold">{exchange}</span>. 
                Con rotación <span className="text-white font-bold">x{multiplier}</span>, tu profit neto estimado es <span className="text-premium-success font-black text-sm ml-1 select-all">{tableRows.find(r => r.isTarget)?.profit.toLocaleString(undefined, { maximumFractionDigits: 0 })} {currency}</span>.
                Fijarás precio en el <span className="text-premium-accent font-bold">TOP #{targetRank}</span> del mercado.
            </p>
          </div>
          <div className="flex items-center justify-end">
            <button 
                onClick={handleExecute}
                className="w-full md:w-auto px-10 py-3.5 bg-premium-accent text-white text-[10px] font-black uppercase tracking-[0.2em] rounded shadow-xl hover:shadow-premium-accent/20 hover:scale-[1.02] active:scale-[0.98] transition-all"
            >
                Fijar Anuncio
            </button>
          </div>
      </div>
    </div>
  );
};

export default BenefitCalculator;
