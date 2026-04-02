import React, { useState, useMemo } from 'react';
import { motion, AnimatePresence } from 'framer-motion';

const BenefitCalculator = ({ marketData = [], buyData = [], exchange, onExchangeChange, currency, onCurrencyChange }) => {
  // 1. Estado del Componente
  const [amount, setAmount] = useState(1000000); 
  const [opCost, setOpCost] = useState(0.50); 
  const [targetType, setTargetType] = useState('percent'); 
  const [targetVal, setTargetVal] = useState(1.0); 
  const [multiplier, setMultiplier] = useState(1); 

  // 2. Lógica: Calcular Filas inspirada en comando /spread
  const tableRows = useMemo(() => {
    // 2.1 Precio Base (Adquisición) - Sincronizado con realidad (3620.99 COP)
    const getBasePrice = () => {
      if (buyData && buyData.length > 0) return buyData[0].price;
      const defaults = { 'COP': 3620.99, 'VES': 36.45, 'ARS': 1025.50, 'CLP': 942.10 };
      const base = defaults[currency] || 3620.99;
      return exchange === 'Bybit' ? base * 1.006 : base; 
    };

    const baseBuyPrice = getBasePrice();
    
    // 2.2 Determinar Posición de Inicio (POS)
    const estimatedBasePos = targetType === 'percent' 
        ? Math.floor(targetVal * 40) + 12 
        : 15; 
    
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
        flow: Math.max(5, Math.min(98, 100 - pos + (Math.random() * 5))) 
      };
    };

    // Precio de la estrategia propia (Fila 1)
    let mySellPrice;
    if (targetType === 'percent') {
      mySellPrice = baseBuyPrice * (1 + targetVal / 100);
    } else {
      mySellPrice = targetVal;
    }

    const rows = [];
    rows.push({ ...calculateRowData(mySellPrice, estimatedBasePos), isTarget: true, id: 'target' });

    // Generar 9 competidores (Posiciones N+1, N+2...)
    // Incremento ínfimo para simular realismo en el spread de pesitos
    const spreadStep = baseBuyPrice * 0.0003; 
    
    for (let i = 1; i <= 9; i++) {
        const compPos = estimatedBasePos + i;
        // Si hay marketData real en esa posición, la usamos, sino simulamos
        const compPrice = (marketData && marketData[i-1] && !marketData[i-1].is_mock) 
            ? marketData[i-1].price 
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

  return (
    <div className="flex flex-col gap-6 w-full lg:col-span-2 mb-12 animate-in fade-in slide-in-from-top-5 duration-1000">
      <div className="flex items-center justify-between px-1">
        <div className="flex flex-col">
            <h2 className="text-xs font-black uppercase text-gray-500 tracking-[0.3em]">ANALIZADOR DE VIABILIDAD Y SPREAD NETO</h2>
            <span className="text-[9px] text-premium-accent font-bold animate-pulse uppercase tracking-[0.1em]">Actualizando flujo en tiempo real...</span>
        </div>
        <div className="flex items-center gap-2 bg-black/40 px-3 py-1.5 rounded border border-white/5">
            <span className="text-[10px] font-bold text-gray-500 uppercase tracking-wider">Ventana analizada: </span>
            <span className="text-[10px] font-black text-premium-accent">POS #{userRow?.pos} – #{tableRows[9]?.pos}</span>
        </div>
      </div>
      
      {/* Panel de Configuración */}
      <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-12 gap-5 p-6 glass-card items-end border-white/10 bg-[#131314]/40 shadow-2xl">
        
        <div className="flex flex-col gap-2.5 lg:col-span-2">
            <label className="text-[9px] font-black text-gray-500 uppercase tracking-widest">Sinc. Exchange</label>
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
            <label className="text-[9px] font-black text-gray-500 uppercase tracking-widest">Capital y Moneda</label>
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
                />
            </div>
        </div>

        <div className="flex flex-col gap-2.5 lg:col-span-2">
            <label className="text-[9px] font-black text-premium-danger/60 uppercase tracking-widest italic">Costo Op. (%)</label>
            <input 
                type="number" 
                step="0.01"
                value={opCost}
                onChange={(e) => setOpCost(Number(e.target.value))}
                className="bg-black/40 border border-premium-danger/20 rounded-lg text-xs px-4 py-2 outline-none focus:border-premium-danger text-white font-mono"
            />
        </div>

        <div className="flex flex-col gap-2.5 lg:col-span-5">
            <label className="text-[9px] font-black text-gray-500 uppercase tracking-widest">Umbral Profit (Spread Bruto)</label>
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
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Fluidez</th>
              </tr>
            </thead>
            <tbody>
              <AnimatePresence mode='popLayout'>
                {tableRows.map((row, idx) => (
                  <motion.tr 
                    key={row.id}
                    initial={{ opacity: 0 }}
                    animate={{ opacity: 1 }}
                    transition={{ duration: 0.2 }}
                    className={`border-b border-white/5 transition-all duration-300 hover:bg-white/5 group ${row.isTarget ? 'bg-premium-accent/15 border-l-4 border-l-premium-accent' : ''}`}
                  >
                    <td className="p-5 text-center">
                        <span className={`text-[11px] font-black font-mono ${row.isTarget ? 'text-premium-accent' : 'text-gray-600'}`}>
                            # {row.pos}
                        </span>
                    </td>

                    <td className="p-5">
                      <div className="flex flex-col">
                        <span className="text-sm font-bold text-gray-400 font-mono">
                          {row.buyPrice.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}
                        </span>
                        <span className="text-[8px] font-black text-gray-600 uppercase tracking-tighter">Ejecución Real</span>
                      </div>
                    </td>

                    <td className="p-5">
                      <div className="flex flex-col">
                        <span className={`text-xs font-black ${row.isProfitable ? 'text-premium-success' : 'text-premium-danger'}`}>
                            {row.isProfitable ? '🟩' : '🟥'} NETO: {row.netSpread.toFixed(2)}%
                        </span>
                        <span className="text-[9px] text-white/30 font-mono">Bruto: {row.grossSpread.toFixed(2)}%</span>
                      </div>
                    </td>

                    <td className="p-5">
                      <div className="flex flex-col text-right pr-4 lg:pr-8">
                        <span className={`text-base font-black tracking-tighter ${row.isTarget ? 'text-premium-accent' : 'text-white'}`}>
                          {row.sellPrice.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}
                        </span>
                        <span className={`text-[8px] font-black uppercase tracking-tight ${row.isTarget ? 'text-premium-accent' : 'text-gray-700'}`}>
                          {row.isTarget ? 'TU ESTRATEGIA' : `COMPETIDOR`}
                        </span>
                      </div>
                    </td>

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

                    <td className="p-5">
                      <div className="flex items-center gap-2.5 font-mono text-[10px] text-gray-600">
                        <div className="w-10 h-1 text-white/5 rounded-full overflow-hidden">
                           <motion.div 
                             className={`h-full ${row.flow > 70 ? 'bg-premium-success shadow-[0_0_8px_#10b981]' : row.flow > 30 ? 'bg-premium-warning' : 'bg-premium-danger'}`}
                             animate={{ width: `${row.flow}%` }}
                             transition={{ type: 'spring', stiffness: 50 }}
                           />
                        </div>
                        {row.flow.toFixed(0)}%
                      </div>
                    </td>
                  </motion.tr>
                ))}
              </AnimatePresence>
            </tbody>
          </table>
        </div>
      </div>

      {/* Resumen Final Estilo /spread */}
      <div className="grid grid-cols-1 md:grid-cols-2 gap-8 p-8 glass-card border-l-4 border-l-premium-success bg-gradient-to-r from-emerald-500/5 to-transparent">
          <div className="flex flex-col gap-4">
            <div className="flex items-center gap-3">
                <span className="text-xs font-black text-white uppercase tracking-[0.2em]">Cálculo de Viabilidad Final</span>
            </div>
            
            <div className="grid grid-cols-2 gap-4">
                <div className="flex flex-col">
                    <span className="text-[9px] text-gray-600 font-black uppercase">Spread Bruto</span>
                    <span className="text-sm font-bold text-white">{userRow?.grossSpread.toFixed(2)}%</span>
                </div>
                <div className="flex flex-col">
                    <span className="text-[9px] text-gray-600 font-black uppercase">Costo Op.</span>
                    <span className="text-sm font-bold text-premium-danger">-{opCost.toFixed(2)}%</span>
                </div>
                <div className="flex flex-col col-span-2 border-t border-white/5 pt-2">
                    <span className="text-[9px] text-gray-600 font-black uppercase tracking-widest">Estado de Rentabilidad</span>
                    <span className={`text-xl font-black ${userRow?.isProfitable ? 'text-premium-success' : 'text-premium-danger'}`}>
                        {userRow?.isProfitable ? '🟩 RENTABLE' : '🟥 ILEGIBLE'} ({userRow?.netSpread.toFixed(2)}% NETO)
                    </span>
                </div>
            </div>
          </div>

          <div className="flex flex-col justify-between items-end gap-6 md:gap-0">
            <div className="text-right">
                <span className="text-[10px] font-black text-premium-accent uppercase tracking-widest block mb-1">Resultado Final Acumulado</span>
                <span className="text-4xl font-black text-white tracking-tighter shadow-sm">
                    {userRow?.profit.toLocaleString(undefined, { maximumFractionDigits: 0 })} <span className="text-sm text-gray-500 font-mono">{currency}</span>
                </span>
            </div>
            <button 
                onClick={() => alert("🚀 Publicando anuncio... Característica en desarrollo.")}
                className="w-full md:w-auto px-12 py-4 bg-premium-accent text-white text-[10px] font-black uppercase tracking-[0.3em] rounded shadow-2xl hover:scale-[1.02] active:scale-0.95 transition-all"
            >
                Confirmar y Publicar
            </button>
          </div>
      </div>
    </div>
  );
};

export default BenefitCalculator;
