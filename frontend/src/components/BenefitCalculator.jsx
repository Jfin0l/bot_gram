import React, { useState, useMemo } from 'react';
import { motion, AnimatePresence } from 'framer-motion';

const BenefitCalculator = ({ marketData = [], buyData = [], exchange, onExchangeChange }) => {
  // 1. Estado del Componente
  const [currency, setCurrency] = useState('COP');
  const [amount, setAmount] = useState(3600000); // Ajustado a ~1000 USDT para realismo
  const [opCost, setOpCost] = useState(0.15); // Default: 0.15%
  const [targetType, setTargetType] = useState('percent'); // 'percent' o 'fixed'
  const [targetVal, setTargetVal] = useState(1.2); // Default: 1.2% profit goal
  const [multiplier, setMultiplier] = useState(1); // Multiplicador Churn (x1, x2, x5)

  // 2. Lógica: Calcular Filas
  const tableRows = useMemo(() => {
    // Si no hay datos, usamos un precio base de prueba dinámico
    const baseBuyPrice = buyData?.[0]?.price || (exchange === 'Binance' ? 3620.0 : 3658.0);
    
    // Calcular Fila Objetivo (Simulando que el usuario quiere VENDER)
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

    // Mercado: El marketData representa las puntas de VENTA (Sell) de la competencia
    const sourceData = marketData && marketData.length > 0 ? marketData : Array.from({ length: 9 });
    
    const marketRows = sourceData.slice(0, 9).map((d, index) => {
      const sellPrice = d?.price || (baseBuyPrice + 2.5 + (index * 1.5)); 
      return {
        id: `market-${index}`,
        isTarget: false,
        sellPrice: sellPrice,
        buyPrice: baseBuyPrice, // Asumimos el mismo costo para simplificar comparativa
        spreadAbs: sellPrice - baseBuyPrice,
        spreadPct: ((sellPrice - baseBuyPrice) / baseBuyPrice) * 100,
        profit: calculateProfit(sellPrice),
        flow: d?.flow || Math.floor(Math.random() * 60) + 10,
      };
    });

    // Combinar y ordenar por precio de venta para determinar el "Ranking"
    return [targetRow, ...marketRows].sort((a, b) => a.sellPrice - b.sellPrice);
  }, [marketData, buyData, amount, opCost, targetType, targetVal, multiplier, exchange]);

  const targetRank = tableRows.findIndex(r => r.isTarget) + 1;

  return (
    <div className="flex flex-col gap-6 w-full lg:col-span-2 mb-12 animate-in fade-in slide-in-from-top-5 duration-1000">
      <div className="flex items-center justify-between px-1">
        <h2 className="text-xs font-black uppercase text-gray-500 tracking-[0.3em]">Analizador de Estrategia y Rentabilidad</h2>
        <div className="flex items-center gap-2 bg-premium-accent/10 px-3 py-1 rounded border border-premium-accent/20">
            <span className="text-[10px] font-bold text-premium-accent uppercase tracking-wider">Ranking Competitivo: #{targetRank}</span>
        </div>
      </div>
      
      {/* Panel de Configuración - Optimizado Grid */}
      <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-12 gap-5 p-6 glass-card items-end border-white/10 bg-[#131314]/40 shadow-2xl">
        
        {/* Exchange Selector - Col Span 2 */}
        <div className="flex flex-col gap-2.5 lg:col-span-2">
            <label className="text-[9px] font-black text-gray-500 uppercase tracking-widest">Plataforma</label>
            <div className="flex bg-black/40 rounded-lg p-1 border border-white/5">
                {['Binance', 'Bybit'].map(ex => (
                    <button 
                        key={ex}
                        onClick={() => onExchangeChange(ex)}
                        className={`flex-1 py-2 px-2 text-[10px] font-black rounded-md transition-all uppercase tracking-tighter ${exchange === ex ? 'bg-premium-accent text-white shadow-lg' : 'text-gray-600 hover:text-white'}`}
                    >
                        {ex}
                    </button>
                ))}
            </div>
        </div>

        {/* Amount Input - Col Span 4 */}
        <div className="flex flex-col gap-2.5 lg:col-span-4">
            <label className="text-[9px] font-black text-gray-500 uppercase tracking-widest">Capital Operativo</label>
            <div className="flex gap-2">
                <select 
                    value={currency} 
                    onChange={(e) => setCurrency(e.target.value)}
                    className="bg-black/40 border border-white/10 rounded-lg text-xs px-3 py-2 text-white outline-none focus:border-premium-accent font-bold cursor-pointer"
                >
                    <option value="COP">COP</option>
                    <option value="VES">VES</option>
                    <option value="ARS">ARS</option>
                </select>
                <input 
                    type="number" 
                    value={amount}
                    onChange={(e) => setAmount(Number(e.target.value))}
                    className="bg-black/40 border border-white/10 rounded-lg text-xs px-4 py-2 flex-1 outline-none focus:border-premium-accent text-white font-mono placeholder:text-gray-700"
                    placeholder="Monto de capital..."
                />
            </div>
        </div>

        {/* OP Cost - Col Span 2 */}
        <div className="flex flex-col gap-2.5 lg:col-span-2">
            <label className="text-[9px] font-black text-gray-500 uppercase tracking-widest">Gastos Op. (%)</label>
            <input 
                type="number" 
                step="0.01"
                value={opCost}
                onChange={(e) => setOpCost(Number(e.target.value))}
                className="bg-black/40 border border-white/10 rounded-lg text-xs px-4 py-2 outline-none focus:border-premium-accent text-white font-mono"
            />
        </div>

        {/* Target Strategy - Col Span 4 */}
        <div className="flex flex-col gap-2.5 lg:col-span-4">
            <label className="text-[9px] font-black text-gray-500 uppercase tracking-widest">Meta de Profit / Precio</label>
            <div className="flex gap-2">
                <select 
                    value={targetType} 
                    onChange={(e) => setTargetType(e.target.value)}
                    className="bg-black/40 border border-white/10 rounded-lg text-xs px-3 py-2 text-white outline-none focus:border-premium-accent font-bold cursor-pointer"
                >
                    <option value="percent">% Yield</option>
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

      {/* Tabla de Análisis - Nueva Estructura Sugerida */}
      <div className="glass-card overflow-hidden border-white/10 bg-white/3 shadow-xl">
        <div className="overflow-x-auto">
          <table className="w-full text-left border-collapse">
            <thead className="bg-[#131314]/80">
              <tr className="border-b border-white/10">
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em] text-center">Pos</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Precio Compra (Buy)</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Spread (Market)</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Precio Venta (Sell)</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Beneficio Neto</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Flujo Vol.</th>
              </tr>
            </thead>
            <tbody>
              <AnimatePresence mode='popLayout'>
                {tableRows.map((row, idx) => (
                  <motion.tr 
                    key={row.id}
                    initial={{ opacity: 0, y: 10 }}
                    animate={{ opacity: 1, y: 0 }}
                    exit={{ opacity: 0, scale: 0.95 }}
                    transition={{ delay: idx * 0.04 }}
                    className={`border-b border-white/5 transition-all duration-300 hover:bg-white/5 group ${row.isTarget ? 'bg-premium-accent/15 border-l-4 border-l-premium-accent' : ''}`}
                  >
                    {/* Position */}
                    <td className="p-5 text-center">
                        <span className={`text-[11px] font-black font-mono ${row.isTarget ? 'text-premium-accent' : 'text-gray-600'}`}>
                            #{idx + 1}
                        </span>
                    </td>

                    {/* Buy Price */}
                    <td className="p-5">
                      <div className="flex flex-col">
                        <span className="text-sm font-bold text-gray-400 font-mono">
                          {row.buyPrice.toLocaleString()}
                        </span>
                        <span className="text-[8px] font-black text-gray-600 uppercase">Costo Base</span>
                      </div>
                    </td>

                    {/* Spread */}
                    <td className="p-5">
                      <div className="flex flex-col">
                        <span className={`text-xs font-black ${row.spreadPct > 1 ? 'text-premium-success' : 'text-premium-warning'}`}>
                            +{row.spreadAbs.toFixed(2)} DIF
                        </span>
                        <div className="flex items-center gap-1.5">
                            <div className="w-1.5 h-1.5 rounded-full bg-premium-success/40" />
                            <span className="text-[11px] text-white/60 font-mono">+{row.spreadPct.toFixed(2)}%</span>
                        </div>
                      </div>
                    </td>

                    {/* Sell Price */}
                    <td className="p-5">
                      <div className="flex flex-col">
                        <span className={`text-base font-black tracking-tighter ${row.isTarget ? 'text-premium-accent animate-pulse' : 'text-white'}`}>
                          {row.sellPrice.toLocaleString()} <span className="text-[10px] opacity-40">{currency}</span>
                        </span>
                        <span className={`text-[8px] font-black uppercase tracking-tight ${row.isTarget ? 'text-premium-accent' : 'text-gray-600'}`}>
                          {row.isTarget ? 'Tu Oferta' : `Competidor`}
                        </span>
                      </div>
                    </td>

                    {/* Profit */}
                    <td className="p-5">
                      <div className="flex flex-col">
                        <span className={`text-base font-black tracking-tighter ${row.profit >= 0 ? 'text-premium-success' : 'text-premium-danger'}`}>
                          {row.profit >= 0 ? '+' : ''}{row.profit.toLocaleString(undefined, { maximumFractionDigits: 0 })}
                        </span>
                        <span className="text-[8px] text-gray-600 font-black uppercase tracking-tighter">
                          Acumulado x{multiplier}
                        </span>
                      </div>
                    </td>

                    {/* Flow */}
                    <td className="p-5">
                      <div className="flex items-center gap-2.5">
                        <div className="w-12 h-1.5 bg-white/5 rounded-full overflow-hidden">
                           <motion.div 
                             className={`h-full ${row.flow > 70 ? 'bg-premium-success shadow-[0_0_6px_#10b981]' : row.flow > 30 ? 'bg-premium-warning' : 'bg-premium-danger'}`}
                             initial={{ width: 0 }}
                             animate={{ width: `${row.flow}%` }}
                             transition={{ duration: 1.2 }}
                           />
                        </div>
                        <span className="text-[10px] font-mono text-gray-500">{row.flow}%</span>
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
            <span className="text-[10px] font-black text-premium-success uppercase tracking-[0.2em]">Proyección Estratégica</span>
            <p className="text-xs text-gray-500 leading-relaxed">
                Utilizando <span className="text-white font-bold">{amount.toLocaleString()} {currency}</span> en <span className="text-premium-accent font-bold">{exchange}</span> con un churn de <span className="text-white font-bold">x{multiplier}</span>, 
                tu utilidad neta esperada es <span className="text-premium-success font-black text-sm ml-1 select-all">{tableRows.find(r => r.isTarget)?.profit.toLocaleString(undefined, { maximumFractionDigits: 0 })} {currency}</span>.
            </p>
          </div>
          <div className="flex items-center justify-end">
            <button className="w-full md:w-auto px-10 py-3.5 bg-premium-accent text-white text-[10px] font-black uppercase tracking-[0.2em] rounded shadow-xl hover:shadow-premium-accent/20 hover:scale-[1.02] active:scale-[0.98] transition-all">
                Ejecutar Anuncio
            </button>
          </div>
      </div>
    </div>
  );
};

export default BenefitCalculator;
