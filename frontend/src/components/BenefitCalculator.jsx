import React, { useState, useMemo } from 'react';
import { motion, AnimatePresence } from 'framer-motion';

const BenefitCalculator = ({ marketData = [], buyData = [], exchange, onExchangeChange, currency, onCurrencyChange }) => {
  // 1. Estado del Componente
  const [amount, setAmount] = useState(1000000); 
  const [opCost, setOpCost] = useState(0.50); 
  const [targetType, setTargetType] = useState('percent'); 
  const [targetVal, setTargetVal] = useState(1.0); 
  const [multiplier, setMultiplier] = useState(1); 

  // 2. Lógica: Calcular Filas inspirada en la realidad de Binance/Bybit
  const tableRows = useMemo(() => {
    // 2.1 Precio Base (Adquisición) - SIN DEFAULTS HARDCODEADOS
    const getBasePrice = () => {
      if (buyData && buyData.length > 0) return buyData[0].price;
      return null; // Forzamos a que espere datos reales
    };

    const baseBuyPrice = getBasePrice();
    if (!baseBuyPrice) return []; // No renderizar filas si no hay datos del worker
    
    // 2.2 Determinar Posición de Inicio (En base al spread real)
    const estimatedBasePos = targetType === 'percent' 
        ? Math.floor(targetVal * 20) + 1  // Estimación simple del bloque
        : 1; 
    
    // 2.3 Cálculo de Precios y Beneficios
    const calculateRowData = (sellPrice, pos, merchant = "Competidor") => {
      const grossSpreadPct = ((sellPrice - baseBuyPrice) / baseBuyPrice) * 100;
      const netSpreadPct = grossSpreadPct - opCost;
      const netProfit = (amount * netSpreadPct) / 100 * multiplier;
      
      return {
        pos,
        merchant,
        buyPrice: baseBuyPrice,
        sellPrice: sellPrice,
        grossSpread: grossSpreadPct,
        netSpread: netSpreadPct,
        profit: netProfit,
        isProfitable: netSpreadPct > 0,
        flow: Math.max(5, Math.min(98, 100 - pos)) 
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
    rows.push({ ...calculateRowData(mySellPrice, estimatedBasePos, "TU ESTRATEGIA"), isTarget: true, id: 'target' });

    // 2.4 Mapear Competidores REALES desde el Backend
    if (marketData && marketData.length > 0) {
        // Tomamos los primeros 9 anuncios reales de venta para comparar
        marketData.slice(0, 9).forEach((ad, index) => {
            rows.push({
                ...calculateRowData(ad.price, index + 1, ad.merchant),
                isTarget: false,
                id: ad.id || `comp-${index}`
            });
        });
    } else {
        // Fallback de simulación solo si no hay datos de profundidad en el API
        const spreadStep = baseBuyPrice * 0.0003; 
        for (let i = 1; i <= 9; i++) {
            rows.push({ 
                ...calculateRowData(mySellPrice + (i * spreadStep), estimatedBasePos + i), 
                isTarget: false, 
                id: `sim-${i}` 
            });
        }
    }

    return rows;
  }, [marketData, buyData, amount, opCost, targetType, targetVal, multiplier, exchange, currency]);

  const userRow = tableRows.find(r => r.isTarget);

  // Si no hay datos, mostrar estado de carga limpio
  if (tableRows.length === 0) {
    return (
        <div className="w-full lg:col-span-2 p-20 glass-card flex flex-col items-center justify-center border-premium-accent/20 bg-premium-accent/5">
            <div className="w-12 h-12 border-4 border-premium-accent border-t-transparent rounded-full animate-spin mb-4"></div>
            <h2 className="text-xl font-black text-white uppercase tracking-widest">Sincronizando con Worker...</h2>
            <p className="text-gray-500 text-sm italic mt-2 text-center">Obteniendo profundidad de mercado real desde RAM Window para {currency}</p>
        </div>
    );
  }

  return (
    <div className="flex flex-col gap-6 w-full lg:col-span-2 mb-12 animate-in fade-in slide-in-from-top-5 duration-1000">
      <div className="flex items-center justify-between px-1">
        <div className="flex flex-col">
            <h2 className="text-xs font-black uppercase text-gray-500 tracking-[0.3em]">CALCULADORA DE BENEFICIOS P2P (REAL-TIME)</h2>
            <div className="flex items-center gap-2 mt-1">
                <span className="relative flex h-2 w-2">
                    <span className="animate-ping absolute inline-flex h-full w-full rounded-full bg-premium-success opacity-75"></span>
                    <span className="relative inline-flex rounded-full h-2 w-2 bg-premium-success"></span>
                </span>
                <span className="text-[9px] text-premium-success font-black uppercase tracking-[0.1em]">Conectado a Order Book Real</span>
            </div>
        </div>
        <div className="flex items-center gap-2 bg-black/40 px-3 py-1.5 rounded border border-white/5">
            <span className="text-[10px] font-bold text-gray-500 uppercase tracking-wider">Base Adquisición:</span>
            <span className="text-[10px] font-black text-white font-mono">
                {userRow?.buyPrice.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })} {currency}
            </span>
        </div>
      </div>
      
      {/* Panel de Configuración */}
      <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-12 gap-5 p-6 glass-card items-end border-white/10 bg-[#131314]/40 shadow-2xl">
        
        <div className="flex flex-col gap-2.5 lg:col-span-2">
            <label className="text-[9px] font-black text-gray-500 uppercase tracking-widest text-center">Mercado</label>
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
            <label className="text-[9px] font-black text-gray-500 uppercase tracking-widest">Monto a Operar</label>
            <div className="flex gap-2">
                <select 
                    value={currency} 
                    onChange={(e) => onCurrencyChange(e.target.value)}
                    className="bg-black/40 border border-white/10 rounded-lg text-[11px] px-2 py-2 text-white outline-none focus:border-premium-accent font-bold cursor-pointer transition-colors"
                >
                    {['COP', 'VES', 'ARS', 'CLP'].map(curr => (
                        <option key={curr} value={curr} className="bg-[#131314]">{curr}</option>
                    ))}
                </select>
                <input 
                    type="number" 
                    value={amount}
                    onChange={(e) => setAmount(Number(e.target.value))}
                    className="bg-black/40 border border-white/10 rounded-lg text-xs px-3 py-2 flex-1 outline-none focus:border-premium-accent text-white font-mono transition-all"
                />
            </div>
        </div>

        <div className="flex flex-col gap-2.5 lg:col-span-2">
            <label className="text-[9px] font-black text-premium-danger/60 uppercase tracking-widest italic">Gastos Op. (%)</label>
            <input 
                type="number" 
                step="0.01"
                value={opCost}
                onChange={(e) => setOpCost(Number(e.target.value))}
                className="bg-black/40 border border-premium-danger/20 rounded-lg text-xs px-4 py-2 outline-none focus:border-premium-danger text-white font-mono italic"
            />
        </div>

        <div className="flex flex-col gap-2.5 lg:col-span-5">
            <label className="text-[9px] font-black text-gray-500 uppercase tracking-widest">Estrategia de Salida (Spread Bruto)</label>
            <div className="flex gap-2">
                <select 
                    value={targetType} 
                    onChange={(e) => setTargetType(e.target.value)}
                    className="bg-black/40 border border-white/10 rounded-lg text-xs px-3 py-2 text-white outline-none focus:border-premium-accent font-bold cursor-pointer"
                >
                    <option value="percent">% Beneficio</option>
                    <option value="fixed">Precio Venta</option>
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
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Costo Adquisición (Anuncios Compra)</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Spread Neto Final</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Precio Salida (Anuncios Venta)</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Utilidad Neta</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Fluidez</th>
              </tr>
            </thead>
            <tbody>
              <AnimatePresence mode='popLayout'>
                {tableRows.map((row) => (
                  <motion.tr 
                    key={row.id}
                    initial={{ opacity: 0 }}
                    animate={{ opacity: 1 }}
                    exit={{ opacity: 0 }}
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
                        <span className="text-[8px] font-black text-gray-600 uppercase tracking-tighter italic">Punta de Compra Mercado</span>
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
                        <span className={`text-[8px] font-black uppercase tracking-tight ${row.isTarget ? 'text-premium-accent' : 'text-gray-700 italic'}`}>
                          {row.isTarget ? 'TU ESTRATEGIA' : row.merchant.substring(0, 15)}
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

      {/* Resumen Final de Viabilidad */}
      <div className="grid grid-cols-1 md:grid-cols-2 gap-8 p-8 glass-card border-l-4 border-l-premium-success bg-gradient-to-r from-emerald-500/5 to-transparent">
          <div className="flex flex-col gap-4">
            <div className="flex items-center gap-3">
                <span className="text-xs font-black text-white uppercase tracking-[0.2em]">Resumen de Análisis de Viabilidad</span>
            </div>
            
            <div className="grid grid-cols-2 gap-4">
                <div className="flex flex-col">
                    <span className="text-[9px] text-gray-600 font-black uppercase">Spread Bruto Estimado</span>
                    <span className="text-sm font-bold text-white">{userRow?.grossSpread.toFixed(2)}%</span>
                </div>
                <div className="flex flex-col">
                    <span className="text-[9px] text-gray-600 font-black uppercase">Costos de Operación</span>
                    <span className="text-sm font-bold text-premium-danger">-{opCost.toFixed(2)}%</span>
                </div>
                <div className="flex flex-col col-span-2 border-t border-white/5 pt-2">
                    <span className="text-[9px] text-gray-600 font-black uppercase tracking-widest">Resultado de Rentabilidad</span>
                    <span className={`text-xl font-black ${userRow?.isProfitable ? 'text-premium-success' : 'text-premium-danger'}`}>
                        {userRow?.isProfitable ? '🟩 OPERACIÓN RENTABLE' : '🟥 OPERACIÓN ILEGIBLE'} ({userRow?.netSpread.toFixed(2)}% NETO)
                    </span>
                </div>
            </div>
          </div>

          <div className="flex flex-col justify-between items-end gap-6 md:gap-0">
            <div className="text-right">
                <span className="text-[10px] font-black text-premium-accent uppercase tracking-widest block mb-1">Utilidad Neta Real Proyectada</span>
                <span className="text-4xl font-black text-white tracking-tighter shadow-sm">
                    {userRow?.profit.toLocaleString(undefined, { maximumFractionDigits: 0 })} <span className="text-sm text-gray-500 font-mono">{currency}</span>
                </span>
            </div>
            <button 
                className="w-full md:w-auto px-12 py-4 bg-premium-accent text-white text-[10px] font-black uppercase tracking-[0.3em] rounded shadow-2xl hover:scale-[1.02] active:scale-0.95 transition-all"
                onClick={() => alert("Función próximamente disponible: Publicación directa del anuncio.")}
            >
                Confirmar y Publicar Anuncio
            </button>
          </div>
      </div>
    </div>
  );
};

export default BenefitCalculator;
