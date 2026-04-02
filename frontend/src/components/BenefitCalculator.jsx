import React, { useState, useMemo } from 'react';
import { motion, AnimatePresence } from 'framer-motion';

const BenefitCalculator = ({ marketData = [] }) => {
  // 1. Estado del Componente
  const [exchange, setExchange] = useState('Bybit');
  const [currency, setCurrency] = useState('COP');
  const [amount, setAmount] = useState(1000000); // Default: 1M COP
  const [opCost, setOpCost] = useState(0.15); // Default: 0.15%
  const [targetType, setTargetType] = useState('percent'); // 'percent' o 'fixed'
  const [targetVal, setTargetVal] = useState(1.5); // Default: 1.5% beneficio
  const [multiplier, setMultiplier] = useState(1); // Multiplicador Churn (x1, x2, x5)

  // 2. Lógica: Calcular Filas
  const tableRows = useMemo(() => {
    // Si no hay datos, usamos un precio base de prueba
    const baseBuyPrice = marketData?.[0]?.price || 4100;
    
    // Calcular Fila Objetivo (Configuración del Usuario)
    let targetPrice;
    if (targetType === 'percent') {
      targetPrice = baseBuyPrice * (1 + targetVal / 100);
    } else {
      targetPrice = targetVal;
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
      flow: 75,
    };

    // Aseguramos que siempre haya al menos 9 filas de mercado para comparar
    const sourceData = marketData && marketData.length > 0 ? marketData : Array.from({ length: 9 });
    
    const marketRows = sourceData.slice(0, 9).map((d, index) => {
      const price = d?.price || baseBuyPrice + (index + 1) * 3.5; // Incremento simulado si no hay datos
      return {
        id: `market-${index}`,
        isTarget: false,
        price: price,
        buy: baseBuyPrice,
        spreadAbs: price - baseBuyPrice,
        spreadPct: ((price - baseBuyPrice) / baseBuyPrice) * 100,
        profit: calculateProfit(price),
        flow: d?.flow || Math.floor(Math.random() * 60) + 10,
      };
    });

    // Combinar y ordenar por precio para determinar el "Ranking"
    const allRows = [targetRow, ...marketRows].sort((a, b) => a.price - b.price);
    return allRows;
  }, [marketData, amount, opCost, targetType, targetVal, multiplier]);

  const targetRank = tableRows.findIndex(r => r.isTarget) + 1;

  return (
    <div className="flex flex-col gap-6 w-full lg:col-span-2 mb-12 animate-in fade-in slide-in-from-top-5 duration-1000">
      <div className="flex items-center justify-between px-1">
        <h2 className="text-xs font-black uppercase text-gray-500 tracking-[0.3em]">Analizador de Estrategia y Rentabilidad</h2>
        <div className="flex items-center gap-2 bg-premium-accent/10 px-3 py-1 rounded border border-premium-accent/20">
            <span className="text-[10px] font-bold text-premium-accent uppercase tracking-wider">Posición en Mercado: #{targetRank}</span>
        </div>
      </div>
      
      {/* Panel de Configuración */}
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-6 gap-6 p-8 glass-card items-end border-white/10 bg-[#131314]/40 shadow-2xl">
        <div className="flex flex-col gap-3">
            <label className="text-[10px] font-black text-gray-400 uppercase tracking-widest">Exchange</label>
            <div className="flex bg-white/5 rounded-lg p-1 border border-white/10">
                {['Binance', 'Bybit'].map(ex => (
                    <button 
                        key={ex}
                        onClick={() => setExchange(ex)}
                        className={`flex-1 py-1.5 px-3 text-[10px] font-black rounded-md transition-all uppercase tracking-tighter ${exchange === ex ? 'bg-premium-accent text-white shadow-lg' : 'text-gray-600 hover:text-white'}`}
                    >
                        {ex}
                    </button>
                ))}
            </div>
        </div>

        <div className="flex flex-col gap-3">
            <label className="text-[10px] font-black text-gray-400 uppercase tracking-widest">Moneda / Monto</label>
            <div className="flex gap-2">
                <select 
                    value={currency} 
                    onChange={(e) => setCurrency(e.target.value)}
                    className="bg-white/5 border border-white/10 rounded-lg text-xs p-2.5 text-white outline-none focus:border-premium-accent font-bold"
                >
                    <option value="COP" className="bg-[#131314]">COP</option>
                    <option value="VES" className="bg-[#131314]">VES</option>
                    <option value="ARS" className="bg-[#131314]">ARS</option>
                </select>
                <input 
                    type="number" 
                    value={amount}
                    onChange={(e) => setAmount(Number(e.target.value))}
                    className="bg-white/5 border border-white/10 rounded-lg text-xs p-2.5 flex-1 outline-none focus:border-premium-accent text-white font-mono"
                    placeholder="Monto..."
                />
            </div>
        </div>

        <div className="flex flex-col gap-3">
            <label className="text-[10px] font-black text-gray-400 uppercase tracking-widest">Costo Operativo (%)</label>
            <input 
                type="number" 
                step="0.01"
                value={opCost}
                onChange={(e) => setOpCost(Number(e.target.value))}
                className="bg-white/5 border border-white/10 rounded-lg text-xs p-2.5 outline-none focus:border-premium-accent text-white font-mono"
            />
        </div>

        <div className="flex flex-col gap-3">
            <label className="text-[10px] font-black text-gray-400 uppercase tracking-widest">Modo Objetivo</label>
            <select 
                value={targetType} 
                onChange={(e) => setTargetType(e.target.value)}
                className="bg-white/5 border border-white/10 rounded-lg text-xs p-2.5 text-white outline-none focus:border-premium-accent font-bold"
            >
                <option value="percent" className="bg-[#131314]">% Ganancia</option>
                <option value="fixed" className="bg-[#131314]">Precio Fijo</option>
            </select>
        </div>

        <div className="flex flex-col gap-3">
            <label className="text-[10px] font-black text-gray-400 uppercase tracking-widest">Valor</label>
            <input 
                type="number" 
                step="0.1"
                value={targetVal}
                onChange={(e) => setTargetVal(Number(e.target.value))}
                className="bg-white/5 border border-white/10 rounded-lg text-xs p-2.5 outline-none focus:border-premium-accent text-white font-mono"
            />
        </div>

        <div className="flex flex-col gap-3">
            <label className="text-[10px] font-black text-gray-400 uppercase tracking-widest">Churn (xVol)</label>
            <div className="flex bg-white/5 rounded-lg p-1 border border-white/10">
                {[1, 2, 5].map(m => (
                    <button 
                        key={m}
                        onClick={() => setMultiplier(m)}
                        className={`flex-1 py-1.5 px-3 text-[10px] font-black rounded-md transition-all uppercase tracking-tighter ${multiplier === m ? 'bg-premium-success text-white shadow-lg' : 'text-gray-600 hover:text-white'}`}
                    >
                        x{m}
                    </button>
                ))}
            </div>
        </div>
      </div>

      {/* Tabla de Análisis */}
      <div className="glass-card overflow-hidden border-white/10 bg-white/3 shadow-xl">
        <div className="overflow-x-auto">
          <table className="w-full text-left border-collapse">
            <thead className="bg-[#131314]/60">
              <tr className="border-b border-white/10">
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.25em]">Precio / Posición</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.25em]">Spread Mercado</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.25em]">Beneficio Neto (Acum)</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.25em]">Pulso Vol.</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.25em]">Estatus Lógica</th>
              </tr>
            </thead>
            <tbody>
              <AnimatePresence mode='popLayout'>
                {tableRows.map((row, idx) => (
                  <motion.tr 
                    key={row.id}
                    initial={{ opacity: 0, x: -10 }}
                    animate={{ opacity: 1, x: 0 }}
                    transition={{ delay: idx * 0.03 }}
                    className={`border-b border-white/5 transition-all duration-300 hover:bg-white/5 group ${row.isTarget ? 'bg-premium-accent/10 border-l-4 border-l-premium-accent relative z-10' : ''}`}
                  >
                    <td className="p-5">
                      <div className="flex flex-col">
                        <span className={`text-base font-black tracking-tighter ${row.isTarget ? 'text-premium-accent scale-105 origin-left' : 'text-white'}`}>
                          {row.price.toLocaleString()} <span className="text-[10px] opacity-40">{currency}</span>
                        </span>
                        <span className={`text-[9px] font-bold uppercase tracking-tight ${row.isTarget ? 'text-premium-accent/80' : 'text-gray-600'}`}>
                          {row.isTarget ? '→ TU ANUNCIO OPTIMIZADO' : `Competidor #${idx + 1}`}
                        </span>
                      </div>
                    </td>
                    <td className="p-5 font-mono">
                      <div className="flex flex-col">
                        <span className="text-xs text-white/50">+{row.spreadAbs.toFixed(2)} DIF</span>
                        <span className="text-[11px] text-premium-success font-black">+{row.spreadPct.toFixed(2)}%</span>
                      </div>
                    </td>
                    <td className="p-5">
                      <div className="flex flex-col">
                        <span className={`text-base font-black tracking-tighter ${row.profit >= 0 ? 'text-premium-success' : 'text-premium-danger'}`}>
                          {row.profit >= 0 ? '+' : ''}{row.profit.toLocaleString(undefined, { maximumFractionDigits: 0 })} <span className="text-[10px] opacity-40">{currency}</span>
                        </span>
                        <span className="text-[9px] text-gray-600 font-bold uppercase tracking-tighter italic opacity-60">
                          Yield con Churn x{multiplier}
                        </span>
                      </div>
                    </td>
                    <td className="p-5">
                      <div className="flex items-center gap-3">
                        <div className="flex-1 h-1.5 bg-white/5 rounded-full overflow-hidden max-w-[80px]">
                           <motion.div 
                             className={`h-full ${row.flow > 70 ? 'bg-premium-success shadow-[0_0_8px_#10b981]' : row.flow > 30 ? 'bg-premium-warning' : 'bg-premium-danger'}`}
                             initial={{ width: 0 }}
                             animate={{ width: `${row.flow}%` }}
                             transition={{ duration: 1 }}
                           />
                        </div>
                        <span className="text-[9px] font-mono text-gray-600">{row.flow}%</span>
                      </div>
                    </td>
                    <td className="p-5">
                       {row.isTarget ? (
                         <div className="flex items-center gap-2">
                             <div className="w-1.5 h-1.5 rounded-full bg-premium-accent animate-pulse shadow-[0_0_10px_#3b82f6]" />
                             <span className="bg-premium-accent/20 text-premium-accent text-[8px] font-black px-2.5 py-1 rounded-sm border border-premium-accent/30 uppercase tracking-[0.2em]">
                               Objetivo #1
                             </span>
                         </div>
                       ) : row.flow > 70 ? (
                         <span className="bg-premium-success/20 text-premium-success text-[8px] font-black px-2.5 py-1 rounded-sm border border-premium-success/30 uppercase tracking-[0.2em]">
                           Alta Rotación
                         </span>
                       ) : (
                         <span className="bg-white/5 text-gray-600 text-[8px] font-black px-2.5 py-1 rounded-sm border border-white/5 uppercase tracking-[0.2em]">
                           Zona Pasiva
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

      {/* Resumen Táctico */}
      <div className="flex flex-col md:flex-row justify-between items-start md:items-center gap-6 p-8 glass-card border-l-4 border-l-premium-success bg-emerald-500/5 shadow-inner">
          <div className="flex flex-col gap-2">
            <span className="text-[10px] font-black text-premium-success uppercase tracking-[0.2em]">Resumen de Estrategia</span>
            <p className="text-xs text-gray-400 max-w-2xl leading-relaxed">
                Con una inversión de <span className="text-white font-bold">{amount.toLocaleString()} {currency}</span> y un flujo de <span className="text-white font-bold">x{multiplier}</span>, 
                tu ganancia potencial es <span className="text-premium-success font-bold">{tableRows.find(r => r.isTarget)?.profit.toLocaleString(undefined, { maximumFractionDigits: 0 })} {currency}</span>. 
                Tu anuncio está compitiendo en la posición <span className="text-premium-accent font-black">#{targetRank}</span> del mercado analizado.
            </p>
          </div>
          <button className="whitespace-nowrap px-8 py-3 bg-premium-accent text-white text-[10px] font-black uppercase tracking-[0.25em] rounded shadow-[0_0_20px_rgba(59,130,246,0.3)] hover:brightness-110 active:scale-95 transition-all">
            Fijar Estrategia
          </button>
      </div>
    </div>
  );
};

export default BenefitCalculator;
