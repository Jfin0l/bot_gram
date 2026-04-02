import React, { useState, useMemo } from 'react';
import { motion, AnimatePresence } from 'framer-motion';

const BenefitCalculator = ({ marketData = [], buyData = [], exchange, onExchangeChange, currency, onCurrencyChange }) => {
  // 1. Estado del Componente
  const [amount, setAmount] = useState(1000000); // Capital Inicial (Sugerido 1M para realismo en COP)
  const [opCost, setOpCost] = useState(0.50); // Costo Operativo (Ejemplo usuario: 0.50%)
  const [targetType, setTargetType] = useState('percent'); 
  const [targetVal, setTargetVal] = useState(1.0); // Objetivo (Ejemplo usuario: 1.0%)
  const [multiplier, setMultiplier] = useState(1); 

  // 2. Lógica: Calcular Filas inspirada en comando /spread
  const tableRows = useMemo(() => {
    // 2.1 Precio Base (Adquisición)
    const getBasePrice = () => {
      if (buyData && buyData.length > 0) return buyData[0].price;
      const defaults = { 'COP': 3820.50, 'VES': 38.25, 'ARS': 1045.00, 'CLP': 955.00 };
      const base = defaults[currency] || 3820.50;
      return exchange === 'Bybit' ? base * 1.005 : base; 
    };

    const baseBuyPrice = getBasePrice();
    
    // 2.2 Determinar Posición de Inicio (POS)
    // En mock simulamos que un profit mayor nos manda más atrás en el libro
    const estimatedBasePos = targetType === 'percent' 
        ? Math.floor(targetVal * 40) + 5 // e.g. 1% -> pos 45
        : 10; 
    
    // 2.3 Cálculo de Precios y Beneficios
    const calculateRowData = (sellPrice, pos) => {
      const grossSpreadPct = ((sellPrice - baseBuyPrice) / baseBuyPrice) * 100;
      const netSpreadPct = grossSpreadPct - opCost;
      const netProfit = (amount * netSpreadPct) / 100 * multiplier;
      
      return {
        pos,
        buyPrice: baseBuyPrice,
        sellPrice: sellPrice,
        grossSpread: grossSpreadPct,
        netSpread: netSpreadPct,
        profit: netProfit,
        isProfitable: netSpreadPct > 0,
        flow: Math.max(10, 100 - pos) // A mayor posición, suele haber menos flujo inmediato
      };
    };

    // Precio de la estrategia propia (Primera Fila)
    let mySellPrice;
    if (targetType === 'percent') {
      mySellPrice = baseBuyPrice * (1 + targetVal / 100);
    } else {
      mySellPrice = targetVal;
    }

    const rows = [];
    rows.push({ ...calculateRowData(mySellPrice, estimatedBasePos), isTarget: true, id: 'target' });

    // Generar 9 competidores inmediatos (Posiciones N+1, N+2...)
    const spreadStep = baseBuyPrice * 0.0005; // Escalón de precio mínimo
    for (let i = 1; i <= 9; i++) {
        const compPos = estimatedBasePos + i;
        // Si hay marketData real y tiene precio para esta posición absoluta, lo usamos.
        // Si no, simulamos un incremento de precio (anuncios más caros/atrás)
        const compPrice = (marketData && marketData[compPos]) 
            ? marketData[compPos].price 
            : mySellPrice + (i * spreadStep);
            
        rows.push({ 
            ...calculateRowData(compPrice, compPos), 
            isTarget: false, 
            id: `comp-${compPos}` 
        });
    }

    return rows;
  }, [marketData, buyData, amount, opCost, targetType, targetVal, multiplier, exchange, currency]);

  const userRow = tableRows.find(r => r.isTarget);

  const handleExecute = () => {
    alert("🚀 Característica en desarrollo: Esta función estará disponible en la próxima actualización.");
  };

  return (
    <div className="flex flex-col gap-6 w-full lg:col-span-2 mb-12 animate-in fade-in slide-in-from-top-5 duration-1000">
      <div className="flex items-center justify-between px-1">
        <h2 className="text-xs font-black uppercase text-gray-500 tracking-[0.3em]">ANALIZADOR DE VIABILIDAD Y SPREAD NETO</h2>
        <div className="flex items-center gap-2 bg-black/40 px-3 py-1.5 rounded border border-white/5">
            <span className="text-[10px] font-bold text-gray-400 uppercase tracking-wider">Bloque analizado: </span>
            <span className="text-[10px] font-black text-premium-accent">POS #{userRow?.pos} – #{tableRows[9]?.pos}</span>
        </div>
      </div>
      
      {/* Panel de Configuración */}
      <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-12 gap-5 p-6 glass-card items-end border-white/10 bg-[#131314]/40 shadow-2xl">
        
        <div className="flex flex-col gap-2.5 lg:col-span-2">
            <label className="text-[9px] font-black text-gray-500 uppercase tracking-widest">Exchange Sync</label>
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

        <div className="flex flex-col gap-2.5 lg:col-span-3">
            <label className="text-[9px] font-black text-gray-500 uppercase tracking-widest">Capital y Divisa</label>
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
                    className="bg-black/40 border border-white/10 rounded-lg text-xs px-3 py-2 flex-1 outline-none focus:border-premium-accent text-white font-mono"
                    placeholder="Monto..."
                />
            </div>
        </div>

        <div className="flex flex-col gap-2.5 lg:col-span-2">
            <label className="text-[9px] font-black text-premium-danger/60 uppercase tracking-widest italic">Costo Operativo (%)</label>
            <input 
                type="number" 
                step="0.01"
                value={opCost}
                onChange={(e) => setOpCost(Number(e.target.value))}
                className="bg-black/40 border border-premium-danger/20 rounded-lg text-xs px-4 py-2 outline-none focus:border-premium-danger text-white font-mono"
            />
        </div>

        <div className="flex flex-col gap-2.5 lg:col-span-5">
            <label className="text-[9px] font-black text-gray-500 uppercase tracking-widest">Umbral de Profit (Spread Bruto)</label>
            <div className="flex gap-2">
                <select 
                    value={targetType} 
                    onChange={(e) => setTargetType(e.target.value)}
                    className="bg-black/40 border border-white/10 rounded-lg text-xs px-3 py-2 text-white outline-none focus:border-premium-accent font-bold cursor-pointer"
                >
                    <option value="percent">% Yield</option>
                    <option value="fixed">Fijo</option>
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
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em] text-center">Pos</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Costo Compra (Buy)</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Spread Neto</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Oferta Venta (Sell)</th>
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
                    transition={{ delay: idx * 0.03 }}
                    className={`border-b border-white/5 transition-all duration-300 hover:bg-white/5 group ${row.isTarget ? 'bg-premium-accent/15 border-l-4 border-l-premium-accent bg-premium-accent/5' : ''}`}
                  >
                    <td className="p-5 text-center">
                        <span className={`text-[11px] font-black font-mono ${row.isTarget ? 'text-premium-accent' : 'text-gray-700'}`}>
                            # {row.pos}
                        </span>
                    </td>

                    <td className="p-5">
                      <div className="flex flex-col">
                        <span className="text-sm font-bold text-gray-400 font-mono">
                          {row.buyPrice.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}
                        </span>
                        <span className="text-[8px] font-black text-gray-600 uppercase">Costo Adquisición</span>
                      </div>
                    </td>

                    <td className="p-5">
                      <div className="flex flex-col">
                        <span className={`text-xs font-black ${row.isProfitable ? 'text-premium-success' : 'text-premium-danger'}`}>
                            {row.isProfitable ? '🟩' : '🟥'} NETO: {row.netSpread.toFixed(2)}%
                        </span>
                        <span className="text-[10px] text-white/30 font-mono italic">Bruto: {row.grossSpread.toFixed(2)}%</span>
                      </div>
                    </td>

                    <td className="p-5">
                      <div className="flex flex-col">
                        <span className={`text-base font-black tracking-tighter ${row.isTarget ? 'text-premium-accent animate-pulse' : 'text-white'}`}>
                          {row.sellPrice.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })} <span className="text-[10px] opacity-40">{currency}</span>
                        </span>
                        <span className={`text-[8px] font-black uppercase tracking-tight ${row.isTarget ? 'text-premium-accent' : 'text-gray-600'}`}>
                          {row.isTarget ? 'ESTRATEGIA ACTIVA' : `COMPETIDOR ADYACENTE`}
                        </span>
                      </div>
                    </td>

                    <td className="p-5">
                      <div className="flex flex-col">
                        <span className={`text-base font-black tracking-tighter ${row.profit >= 0 ? 'text-premium-success' : 'text-premium-danger'}`}>
                          {row.profit >= 0 ? '+' : ''}{row.profit.toLocaleString(undefined, { maximumFractionDigits: 0 })}
                        </span>
                        <span className="text-[8px] text-gray-600 font-black uppercase tracking-tighter italic">
                           Result x{multiplier}
                        </span>
                      </div>
                    </td>

                    <td className="p-5">
                      <div className="flex items-center gap-2.5 font-mono text-[10px] text-gray-600">
                        <div className="w-10 h-1.5 bg-white/5 rounded-full overflow-hidden">
                           <motion.div 
                             className={`h-full ${row.flow > 70 ? 'bg-premium-success' : row.flow > 30 ? 'bg-premium-warning' : 'bg-premium-danger'}`}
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

      {/* Resumen Táctico Estilo /spread */}
      <div className="grid grid-cols-1 md:grid-cols-2 gap-8 p-8 glass-card border-l-4 border-l-premium-success bg-gradient-to-r from-emerald-500/5 to-transparent shadow-2xl">
          <div className="flex flex-col gap-4">
            <div className="flex items-center gap-3">
                <div className="w-1.5 h-6 bg-premium-success rounded-full" />
                <span className="text-xs font-black text-white uppercase tracking-[0.2em]">Análisis de Supervivencia</span>
            </div>
            
            <div className="grid grid-cols-2 gap-4">
                <div className="flex flex-col">
                    <span className="text-[9px] text-gray-600 font-black uppercase">Spread Bruto</span>
                    <span className="text-sm font-bold text-white">{userRow?.grossSpread.toFixed(2)}%</span>
                </div>
                <div className="flex flex-col">
                    <span className="text-[9px] text-gray-600 font-black uppercase">Gastos Op.</span>
                    <span className="text-sm font-bold text-premium-danger">-{opCost.toFixed(2)}%</span>
                </div>
                <div className="flex flex-col col-span-2 border-t border-white/5 pt-2">
                    <span className="text-[9px] text-gray-600 font-black uppercase">Spread Neto Final</span>
                    <span className={`text-lg font-black ${userRow?.isProfitable ? 'text-premium-success' : 'text-premium-danger'}`}>
                        {userRow?.netSpread.toFixed(2)}% ({userRow?.isProfitable ? 'RENTABLE' : 'ILEGIBLE'})
                    </span>
                </div>
            </div>
          </div>

          <div className="flex flex-col justify-between items-end">
            <div className="text-right">
                <span className="text-[10px] font-black text-premium-accent uppercase tracking-widest block mb-1">Utilidad Neta Real</span>
                <span className="text-3xl font-black text-white tracking-tighter">
                    {userRow?.profit.toLocaleString(undefined, { maximumFractionDigits: 0 })} <span className="text-sm text-gray-600">{currency}</span>
                </span>
            </div>
            <button 
                onClick={handleExecute}
                className="w-full md:w-auto mt-4 px-12 py-4 bg-premium-accent text-white text-[10px] font-black uppercase tracking-[0.2em] rounded shadow-2xl hover:shadow-premium-accent/40 hover:scale-[1.02] active:scale-[0.98] transition-all"
            >
                Confirmar y Publicar
            </button>
          </div>
      </div>
    </div>
  );
};

export default BenefitCalculator;
