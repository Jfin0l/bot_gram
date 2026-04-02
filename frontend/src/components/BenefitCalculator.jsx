import React, { useState, useMemo } from 'react';
import { motion, AnimatePresence } from 'framer-motion';

const BenefitCalculator = ({ marketData = [], buyData = [], exchange, onExchangeChange, currency, onCurrencyChange }) => {
  // 1. Estado del Componente
  const [amount, setAmount] = useState(1000000); 
  const [opCost, setOpCost] = useState(0.50); 
  const [targetType, setTargetType] = useState('percent'); 
  const [targetVal, setTargetVal] = useState(1.0); 
  const [multiplier, setMultiplier] = useState(1); 

  // 2. Motor de Cálculo: Mapeo de Posición y Bloque de Mercado
  const tableRows = useMemo(() => {
    // 2.1 Precio Base de Adquisición (Adquisición Real vs Simulación)
    const getBasePrice = () => {
      if (buyData && buyData.length > 0) return buyData[0].price;
      return null; 
    };

    const baseBuyPrice = getBasePrice();
    if (!baseBuyPrice) return [];

    // 2.2 Calcular mi Precio de Salida
    let mySellPrice;
    if (targetType === 'percent') {
      mySellPrice = baseBuyPrice * (1 + targetVal / 100);
    } else {
      mySellPrice = targetVal;
    }

    // 2.3 DETERMINAR POSICIÓN REAL (Rank)
    // En el lado Venta (Sell), los anuncios se listan de menor a mayor precio.
    // Buscamos dónde encaja nuestro precio de venta proyectado.
    let myPos = marketData.findIndex(ad => ad.price > mySellPrice);
    if (myPos === -1) myPos = marketData.length > 0 ? marketData.length : 10;
    const finalMyPos = myPos + 1; // Ajuste a 1-indexed

    const calculateRowContent = (buyP, sellP, pos, merchant = "Competidor") => {
      const grossSpreadPct = ((sellP - buyP) / buyP) * 100;
      const netSpreadPct = grossSpreadPct - opCost;
      const netProfit = (amount * netSpreadPct) / 100 * multiplier;
      
      return {
        pos,
        merchant,
        buyPrice: buyP,
        sellPrice: sellP,
        grossSpread: grossSpreadPct,
        netSpread: netSpreadPct,
        profit: netProfit,
        isProfitable: netSpreadPct > 0,
        flow: Math.max(5, Math.min(98, 100 - pos)) 
      };
    };

    const rows = [];
    
    // FILA 1: Tu Estrategia
    rows.push({ 
        ...calculateRowContent(baseBuyPrice, mySellPrice, finalMyPos, "TU ESTRATEGIA"), 
        isTarget: true, 
        id: 'target' 
    });

    // FILAS 2-10: Competidores Reales en Posiciones Adyacentes (N+1, N+2...)
    for (let i = 0; i < 9; i++) {
        const nextPosIndex = myPos + i; // Empezamos desde donde quedamos nosotros
        const currentPos = finalMyPos + (i + 1);
        
        // Obtenemos los precios reales de los anuncios en esa posición del libro
        // Si no existen (fin del libro), simulamos un incremento mínimo
        const realSellAd = marketData[nextPosIndex];
        const realBuyAd = buyData[nextPosIndex];
        
        const bPrice = realBuyAd ? realBuyAd.price : baseBuyPrice;
        const sPrice = realSellAd ? realSellAd.price : mySellPrice + (baseBuyPrice * 0.0005 * (i + 1));
        const nick = realSellAd ? realSellAd.merchant : `Anuncio #${currentPos}`;

        rows.push({
            ...calculateRowContent(bPrice, sPrice, currentPos, nick),
            isTarget: false,
            id: `comp-${currentPos}`
        });
    }

    return rows;
  }, [marketData, buyData, amount, opCost, targetType, targetVal, multiplier, exchange, currency]);

  const userRow = tableRows.find(r => r.isTarget);

  if (tableRows.length === 0) {
    return (
        <div className="w-full lg:col-span-2 p-20 glass-card flex flex-col items-center justify-center border-premium-accent/20 bg-premium-accent/5">
            <div className="w-12 h-12 border-4 border-premium-accent border-t-transparent rounded-full animate-spin mb-4"></div>
            <h2 className="text-xl font-black text-white uppercase tracking-widest">Calculando Posición en el Libro...</h2>
            <p className="text-gray-500 text-sm italic mt-2 text-center">Sincronizando RAM Window para el par {currency}</p>
        </div>
    );
  }

  return (
    <div className="flex flex-col gap-6 w-full lg:col-span-2 mb-12 animate-in fade-in slide-in-from-top-5 duration-1000">
      <div className="flex items-center justify-between px-1">
        <div className="flex flex-col">
            <h2 className="text-xs font-black uppercase text-gray-500 tracking-[0.3em]">ANÁLISIS DE POSICIONAMIENTO (/spread)</h2>
            <div className="flex items-center gap-2 mt-1">
                <span className="relative flex h-2 w-2">
                    <span className="animate-ping absolute inline-flex h-full w-full rounded-full bg-premium-success opacity-75"></span>
                    <span className="relative inline-flex rounded-full h-2 w-2 bg-premium-success"></span>
                </span>
                <span className="text-[9px] text-premium-success font-black uppercase tracking-[0.1em]">Conexión Activa: Datos Reales Profundidad 100</span>
            </div>
        </div>
        <div className="flex items-center gap-4">
            <div className="flex flex-col items-end">
                <span className="text-[9px] font-black text-gray-600 uppercase tracking-widest">Base Compra Mercado</span>
                <span className="text-[11px] font-black text-white font-mono">
                    {buyData[0]?.price.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}
                </span>
            </div>
            <div className="h-8 w-px bg-white/10 mx-2" />
            <div className="flex bg-black/40 px-3 py-1.5 rounded border border-white/5 items-center gap-2">
                <span className="text-[10px] font-bold text-gray-400 uppercase">Posición Proyectada:</span>
                <span className="text-sm font-black text-premium-accent"># {userRow?.pos}</span>
            </div>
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
            <label className="text-[9px] font-black text-gray-500 uppercase tracking-widest">Capital Operativo</label>
            <div className="flex gap-2">
                <select 
                    value={currency} 
                    onChange={(e) => onCurrencyChange(e.target.value)}
                    className="bg-black/40 border border-white/10 rounded-lg text-[11px] px-2 py-2 text-white outline-none focus:border-premium-accent font-bold"
                >
                    {['COP', 'VES', 'ARS', 'CLP'].map(curr => (
                        <option key={curr} value={curr} className="bg-[#131314]">{curr}</option>
                    ))}
                </select>
                <input 
                    type="number" 
                    value={amount}
                    onChange={(e) => setAmount(Number(e.target.value))}
                    className="bg-black/40 border border-white/10 rounded-lg text-xs px-3 py-2 flex-1 outline-none text-white font-mono"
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
                className="bg-black/40 border border-premium-danger/20 rounded-lg text-xs px-4 py-2 outline-none text-white font-mono italic"
            />
        </div>

        <div className="flex flex-col gap-2.5 lg:col-span-5">
            <label className="text-[9px] font-black text-gray-500 uppercase tracking-widest">Objetivo de Venta (Spread Bruto)</label>
            <div className="flex gap-2">
                <select 
                    value={targetType} 
                    onChange={(e) => setTargetType(e.target.value)}
                    className="bg-black/40 border border-white/10 rounded-lg text-xs px-3 py-2 text-white outline-none font-bold"
                >
                    <option value="percent">% Yield</option>
                    <option value="fixed">Precio Fijo</option>
                </select>
                <input 
                    type="number" 
                    step="0.1"
                    value={targetVal}
                    onChange={(e) => setTargetVal(Number(e.target.value))}
                    className="bg-black/40 border border-white/10 rounded-lg text-xs px-4 py-2 flex-1 outline-none text-white font-mono"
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

      {/* Tabla de Análisis Relacional */}
      <div className="glass-card overflow-hidden border-white/10 bg-white/3 shadow-xl">
        <div className="overflow-x-auto">
          <table className="w-full text-left border-collapse">
            <thead className="bg-[#131314]/80">
              <tr className="border-b border-white/10">
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em] text-center">Pos</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Costo Compra (Ads Buy)</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Spread Neto Final</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Precio Venta (Ads Sell)</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Utilidad Real</th>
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
                    className={`border-b border-white/5 transition-all duration-300 hover:bg-white/5 group ${row.isTarget ? 'bg-premium-accent/15 border-l-4 border-l-premium-accent font-bold' : ''}`}
                  >
                    <td className="p-5 text-center">
                        <span className={`text-xs font-black font-mono ${row.isTarget ? 'text-premium-accent' : 'text-gray-700'}`}>
                            #{row.pos}
                        </span>
                    </td>

                    <td className="p-5">
                      <div className="flex flex-col">
                        <span className={`text-sm font-mono ${row.isTarget ? 'text-white' : 'text-gray-400'}`}>
                          {row.buyPrice.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}
                        </span>
                        <span className="text-[8px] font-black text-gray-600 uppercase tracking-tighter">Entrada Anuncio N-{row.pos}</span>
                      </div>
                    </td>

                    <td className="p-5">
                      <div className="flex flex-col">
                        <span className={`text-xs font-black ${row.isProfitable ? 'text-premium-success' : 'text-premium-danger'}`}>
                            {row.isProfitable ? '🟩' : '🟥'} {row.netSpread.toFixed(2)}% NETO
                        </span>
                        <span className="text-[9px] text-white/30 font-mono">Bruto: {row.grossSpread.toFixed(2)}%</span>
                      </div>
                    </td>

                    <td className="p-5 text-right pr-6 lg:pr-10">
                      <div className="flex flex-col">
                        <span className={`text-base font-black tracking-tighter ${row.isTarget ? 'text-premium-accent shadow-premium-accent/20' : 'text-white'}`}>
                          {row.sellPrice.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}
                        </span>
                        <span className={`text-[8px] font-black uppercase tracking-tight ${row.isTarget ? 'text-premium-accent' : 'text-gray-700 italic'}`}>
                          {row.merchant}
                        </span>
                      </div>
                    </td>

                    <td className="p-5">
                      <div className="flex flex-col">
                        <span className={`text-base font-black tracking-tighter ${row.profit >= 0 ? 'text-premium-success' : 'text-premium-danger'}`}>
                          {row.profit >= 0 ? '+' : ''}{row.profit.toLocaleString(undefined, { maximumFractionDigits: 0 })}
                        </span>
                        <span className="text-[8px] text-gray-600 font-black uppercase tracking-tighter italic">
                           Cach x{multiplier}
                        </span>
                      </div>
                    </td>

                    <td className="p-5">
                      <div className="flex items-center gap-2.5 font-mono text-[10px] text-gray-600">
                        <div className="w-10 h-1 bg-white/5 rounded-full overflow-hidden">
                           <motion.div 
                             className={`h-full ${row.flow > 70 ? 'bg-premium-success' : row.flow > 30 ? 'bg-premium-warning' : 'bg-premium-danger'}`}
                             animate={{ width: `${row.flow}%` }}
                             transition={{ type: 'spring', stiffness: 50 }}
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

      {/* Resumen táctico de viabilidad */}
      <div className="grid grid-cols-1 md:grid-cols-2 gap-8 p-8 glass-card border-l-4 border-l-premium-success bg-gradient-to-r from-emerald-500/5 to-transparent">
          <div className="flex flex-col gap-4">
            <h3 className="text-xs font-black text-white uppercase tracking-[0.2em] opacity-80">Check de Viabilidad de Anuncio</h3>
            <div className="grid grid-cols-2 gap-4">
                <div className="flex flex-col">
                    <span className="text-[9px] text-gray-600 font-black uppercase">Spread Bruto Estimado</span>
                    <span className="text-sm font-bold text-white">{userRow?.grossSpread.toFixed(2)}%</span>
                </div>
                <div className="flex flex-col">
                    <span className="text-[9px] text-gray-600 font-black uppercase">Carga Impositiva/Op.</span>
                    <span className="text-sm font-bold text-premium-danger">-{opCost.toFixed(2)}%</span>
                </div>
                <div className="flex flex-col col-span-2 border-t border-white/5 pt-2">
                    <span className="text-[9px] text-gray-600 font-black uppercase tracking-widest">DIAGNÓSTICO FINAL</span>
                    <span className={`text-xl font-black ${userRow?.isProfitable ? 'text-premium-success' : 'text-premium-danger'}`}>
                        {userRow?.isProfitable ? '✅ ESTRATEGIA RENTABLE' : '❌ ESTRATEGIA ILEGIBLE'} ({userRow?.netSpread.toFixed(2)}% NETO)
                    </span>
                </div>
            </div>
          </div>

          <div className="flex flex-col justify-between items-end gap-6 md:gap-0">
            <div className="text-right">
                <span className="text-[10px] font-black text-premium-accent uppercase tracking-widest block mb-1">Utilidad Neta (Acumulado Real)</span>
                <span className="text-4xl font-black text-white tracking-tighter">
                    {userRow?.profit.toLocaleString(undefined, { maximumFractionDigits: 0 })} <span className="text-sm text-gray-500 font-mono">{currency}</span>
                </span>
            </div>
            <button 
                className="w-full md:w-auto px-12 py-4 bg-premium-accent text-white text-[10px] font-black uppercase tracking-[0.3em] rounded shadow-2xl hover:scale-[1.02] active:scale-0.95 transition-all"
                onClick={() => alert("Publicación directa habilitada próximamente.")}
            >
                Confirmar y Publicar
            </button>
          </div>
      </div>
    </div>
  );
};

export default BenefitCalculator;
