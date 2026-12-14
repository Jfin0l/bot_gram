import React, { useState, useEffect, useRef } from 'react';
import { motion, AnimatePresence } from 'framer-motion';

const BenefitCalculator = ({ 
    strategyData, 
    isLoadingStrategy,
    exchange, 
    onExchangeChange, 
    currency, 
    onCurrencyChange,
    amount,
    setAmount,
    opCost,
    setOpCost,
    targetType,
    setTargetType,
    targetVal,
    setTargetVal,
    multiplier,
    setMultiplier
}) => {
  const [copied, setCopied] = useState(false);
  const copyTimerRef = useRef(null);

  useEffect(() => {
    return () => {
      if (copyTimerRef.current) clearTimeout(copyTimerRef.current);
    };
  }, []);

  const handleCopySuggestedPrices = async () => {
    const block = strategyData?.market_block || [];
    const targetRow = block.find((item) => item.is_target) || block[0];
    if (!targetRow || !strategyData?.result) return;

    const fmtPrice = (val) =>
      Number(val).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 });
    const summary = [
      `${exchange.toUpperCase()} USDT-${currency} | POS #${strategyData.result.recommended_pos}`,
      `Compra (Merchant vende): ${fmtPrice(targetRow.buy.price)} ${currency}`,
      `Venta (Merchant compra): ${fmtPrice(targetRow.sell.price)} ${currency}`,
      `Spread Neto: ${strategyData.result.actual_net_spread.toFixed(2)}%`,
    ].join(' | ');

    try {
      if (navigator.clipboard && window.isSecureContext) {
        await navigator.clipboard.writeText(summary);
      } else {
        const textarea = document.createElement('textarea');
        textarea.value = summary;
        textarea.setAttribute('readonly', '');
        textarea.style.position = 'fixed';
        textarea.style.opacity = '0';
        document.body.appendChild(textarea);
        textarea.select();
        document.execCommand('copy');
        document.body.removeChild(textarea);
      }
      setCopied(true);
      if (copyTimerRef.current) clearTimeout(copyTimerRef.current);
      copyTimerRef.current = setTimeout(() => setCopied(false), 2500);
    } catch (err) {
      console.error('No se pudieron copiar los precios sugeridos:', err);
    }
  };
  
  if (!strategyData) {
    return (
        <div className="w-full p-20 glass-card flex flex-col items-center justify-center border-premium-accent/20 bg-premium-accent/5">
            <div className="w-12 h-12 border-4 border-premium-accent border-t-transparent rounded-full animate-spin mb-4"></div>
            <h2 className="text-xl font-black text-white uppercase tracking-widest">Sincronizando Estrategia...</h2>
            <p className="text-gray-500 text-sm italic mt-2 text-center">Buscando el mejor punto de entrada para un spread del {targetVal}% neto.</p>
        </div>
    );
  }

  if (strategyData.status === 'not_found' || strategyData.status === 'error') {
    const isNotFound = strategyData.status === 'not_found';
    return (
        <div className="w-full p-16 glass-card border-premium-danger/30 bg-premium-danger/5 flex flex-col items-center gap-8">
            <div className="w-16 h-16 rounded-full bg-premium-danger/20 flex items-center justify-center border border-premium-danger/40">
                <span className="text-3xl">{isNotFound ? '⚖️' : '⚠️'}</span>
            </div>
            <div className="text-center max-w-2xl">
                <h2 className="text-2xl font-black text-white uppercase tracking-tighter mb-4">
                   {isNotFound ? 'Mercado muy Ajustado' : 'Fallo en Sincronización'}
                </h2>
                <div className="space-y-4">
                    <p className="text-gray-300 text-base leading-relaxed">
                        {isNotFound 
                            ? `Para obtener un ${targetVal}% de profit neto, tendrías que posicionarte más allá del anuncio ${strategyData.max_positions_scanned || 50}, donde el mercado es menos líquido y la ejecución es más lenta.` 
                            : 'No se pudo conectar con el motor de cálculo táctico.'}
                    </p>
                    {isNotFound && (
                        <div className="p-4 bg-white/5 rounded-lg border border-white/10 text-sm text-gray-400 italic">
                            💡 <strong className="text-white">Consejo para Merchants:</strong> En este momento, el spread del mercado es pequeño. Sugerimos bajar tu profit objetivo o reducir costos operativos para encontrar una posición competitiva en el <span className="text-premium-accent">Top 50</span>.
                        </div>
                    )}
                </div>

                {isNotFound && strategyData.details && (
                  <div className="mt-8 pt-6 border-t border-white/5">
                    <p className="text-[10px] text-gray-500 uppercase font-black tracking-widest mb-3">Diagnóstico Táctico (Avanzado)</p>
                    <div className="flex justify-center gap-8 text-xs font-mono">
                      <div className="flex flex-col gap-1">
                        <span className="text-gray-500">Analizados</span>
                        <span className="text-white font-bold">{strategyData.max_positions_scanned} Ads</span>
                      </div>
                      <div className="flex flex-col gap-1">
                        <span className="text-gray-500">Costo Op.</span>
                        <span className="text-premium-danger font-bold">{strategyData.details.op_cost}%</span>
                      </div>
                      <div className="flex flex-col gap-1">
                        <span className="text-gray-500">Gross Necesario</span>
                        <span className="text-premium-accent font-bold">{strategyData.details.required_gross}%</span>
                      </div>
                    </div>
                  </div>
                )}
            </div>
            
            <div className="flex flex-col sm:flex-row gap-4 w-full justify-center">
                <button 
                  onClick={() => setTargetVal(Math.max(0.1, targetVal - 0.1))}
                  className="px-8 py-3 bg-white/5 hover:bg-white/10 border border-white/10 rounded-xl text-[11px] font-black uppercase tracking-widest transition-all"
                >
                    Reducir Objetivo a {(targetVal - 0.1).toFixed(1)}%
                </button>
                <button 
                  onClick={() => window.location.reload()}
                  className="px-8 py-3 bg-gradient-to-r from-premium-danger to-red-700 text-white rounded-xl text-[11px] font-black uppercase tracking-widest shadow-2xl shadow-premium-danger/20 hover:scale-105 transition-all"
                >
                    Reintentar Sincronización
                </button>
            </div>
        </div>
    );
  }

  const { result, market_block, calculation } = strategyData;

  return (
    <div className="flex flex-col gap-6 w-full mb-12 animate-in fade-in slide-in-from-top-5 duration-1000">
      <div className="flex items-center justify-between px-1">
        <div className="flex flex-col">
            <h2 className="text-xs font-black uppercase text-gray-500 tracking-[0.3em]">ANÁLISIS ESTRATÉGICO DE SUPERVIVENCIA (/spread)</h2>
            <div className="flex items-center gap-2 mt-1">
                <span className="relative flex h-2 w-2">
                    <span className={`relative inline-flex rounded-full h-2 w-2 ${isLoadingStrategy ? 'bg-premium-warning animate-pulse' : 'bg-premium-success'}`}></span>
                </span>
                <span className={`text-[9px] font-black uppercase tracking-[0.1em] ${isLoadingStrategy ? 'text-premium-warning' : 'text-premium-success'}`}>
                    {isLoadingStrategy ? 'Recalculando posición...' : 'Posición Óptima Encontrada'}
                </span>
            </div>
        </div>
        <div className="flex items-center gap-4">
            <div className="flex flex-col items-end">
                <span className="text-[9px] font-black text-gray-600 uppercase tracking-widest">Spread Bruto Requerido</span>
                <span className="text-[11px] font-black text-white font-mono">
                    {calculation.required_gross.toFixed(2)}%
                </span>
            </div>
            <div className="h-8 w-px bg-white/10 mx-2" />
            <div className="flex bg-black/40 px-3 py-1.5 rounded border border-white/5 items-center gap-2">
                <span className="text-[10px] font-bold text-gray-400 uppercase">POS RECOMENDADA:</span>
                <span className="text-sm font-black text-premium-accent"># {result.recommended_pos}</span>
            </div>
        </div>
      </div>
      
      {/* Panel de Configuración */}
      <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-12 gap-5 p-6 glass-card items-end border-white/10 bg-[#131314]/40 shadow-2xl">
        
        <div className="flex flex-col gap-2.5 lg:col-span-2">
            <label className="text-[9px] font-black text-gray-500 uppercase tracking-widest text-center">Exchange</label>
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
            <label className="text-[9px] font-black text-gray-500 uppercase tracking-widest">Capital de Trabajo</label>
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
            <label className="text-[9px] font-black text-gray-500 uppercase tracking-widest">Umbral Profit Neto Deseado</label>
            <div className="flex gap-2">
                <select 
                    value={targetType} 
                    onChange={(e) => setTargetType(e.target.value)}
                    className="bg-black/40 border border-white/10 rounded-lg text-xs px-3 py-2 text-white outline-none font-bold"
                >
                    <option value="percent">% Neto (&gt;N)</option>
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

      {/* Tabla Estilo Exchange Mirror */}
      <div className="glass-card overflow-hidden border-white/10 bg-white/3 shadow-xl">
        <div className="overflow-x-auto">
          <table className="w-full text-left border-collapse">
            <thead className="bg-[#131314]/80">
              <tr className="border-b border-white/10">
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em] text-center">Pos</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Mercado Compra (Merchant Vende)</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Cálculo Spread Neto</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Mercado Venta (Merchant Compra)</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Beneficio Unitario</th>
                <th className="p-5 text-[9px] font-black text-gray-500 uppercase tracking-[0.2em]">Estado</th>
              </tr>
            </thead>
            <tbody>
              <AnimatePresence mode='popLayout'>
                {market_block.map((item) => (
                  <motion.tr 
                    key={item.pos}
                    initial={{ opacity: 0 }}
                    animate={{ opacity: 1 }}
                    exit={{ opacity: 0 }}
                    className={`border-b border-white/5 transition-all duration-300 hover:bg-white/5 group ${item.is_target ? 'bg-premium-accent/15 border-l-4 border-l-premium-accent font-bold' : ''}`}
                  >
                    <td className="p-5 text-center">
                        <span className={`text-xs font-black font-mono ${item.is_target ? 'text-premium-accent' : 'text-gray-700'}`}>
                            #{item.pos}
                        </span>
                    </td>

                    <td className="p-5">
                      <div className="flex flex-col">
                        <span className={`text-base font-black tracking-tighter ${item.is_target ? 'text-premium-accent' : 'text-white'}`}>
                          {item.buy.price.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}
                        </span>
                        <span
                          title={item.buy.merchant}
                          className="text-[8px] font-black text-gray-600 uppercase tracking-tighter truncate max-w-[160px]"
                        >
                            {item.buy.merchant}
                        </span>
                      </div>
                    </td>

                    <td className="p-5">
                      <div className="flex flex-col">
                        <span className={`text-xs font-black ${item.metrics.net_spread > 0 ? 'text-premium-success' : 'text-premium-danger'}`}>
                            {item.metrics.net_spread > 0 ? '🟩' : '🟥'} {item.metrics.net_spread.toFixed(2)}% NETO
                        </span>
                        <span className="text-[9px] text-white/30 font-mono">Bruto: {item.metrics.gross_spread.toFixed(2)}%</span>
                      </div>
                    </td>

                    <td className="p-5">
                      <div className="flex flex-col text-right pr-6 lg:pr-10">
                        <span className={`text-sm font-mono ${item.is_target ? 'text-white' : 'text-gray-400'}`}>
                          {item.sell.price.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}
                        </span>
                        <span
                          title={item.sell.merchant}
                          className={`text-[8px] font-black uppercase tracking-tight ${item.is_target ? 'text-premium-accent' : 'text-gray-700 italic'} truncate max-w-[160px]`}
                        >
                          {item.sell.merchant}
                        </span>
                      </div>
                    </td>

                    <td className="p-5">
                      <div className="flex flex-col">
                        {(() => {
                           const profit = (amount * item.metrics.net_spread) / 100 * multiplier;
                           return (
                             <>
                                <span className={`text-base font-black tracking-tighter ${profit >= 0 ? 'text-premium-success' : 'text-premium-danger'}`}>
                                    {profit >= 0 ? '+' : ''}{profit.toLocaleString(undefined, { maximumFractionDigits: 0 })}
                                </span>
                                <span className="text-[8px] text-gray-600 font-black uppercase tracking-tighter italic">
                                    Total x{multiplier}
                                </span>
                             </>
                           );
                        })()}
                      </div>
                    </td>

                    <td className="p-5">
                       <span className={`text-[9px] font-black px-2 py-1 rounded border ${item.is_target ? 'border-premium-accent text-premium-accent' : 'border-white/5 text-gray-600'}`}>
                           {item.is_target ? 'TU PUNTO' : 'COMPETENCIA'}
                       </span>
                    </td>
                  </motion.tr>
                ))}
              </AnimatePresence>
            </tbody>
          </table>
        </div>
      </div>

      {/* Resumen táctico Final */}
      <div className="grid grid-cols-1 md:grid-cols-2 gap-8 p-8 glass-card border-l-4 border-l-premium-success bg-gradient-to-r from-emerald-500/5 to-transparent">
          <div className="flex flex-col gap-4">
            <h3 className="text-xs font-black text-white uppercase tracking-[0.2em] opacity-80">Check de Supervivencia (/spread {targetVal}%)</h3>
            <div className="grid grid-cols-2 gap-4">
                <div className="flex flex-col">
                    <span className="text-[9px] text-gray-600 font-black uppercase">Spread Bruto en POS #{result.recommended_pos}</span>
                    <span className="text-sm font-bold text-white">{result.actual_gross_spread.toFixed(2)}%</span>
                </div>
                <div className="flex flex-col">
                    <span className="text-[9px] text-gray-600 font-black uppercase">Castigo por Costo Operativo</span>
                    <span className="text-sm font-bold text-premium-danger">-{opCost.toFixed(2)}%</span>
                </div>
                <div className="flex flex-col col-span-2 border-t border-white/5 pt-2">
                    <span className="text-[9px] text-gray-600 font-black uppercase tracking-widest">DIAGNÓSTICO ESTRATÉGICO</span>
                    <span className={`text-xl font-black ${result.actual_net_spread > 0 ? 'text-premium-success' : 'text-premium-danger'}`}>
                        {result.actual_net_spread > 0 ? '✅ RENTABILIDAD CONFIRMADA' : '❌ ZONA DE PÉRDIDA'} ({result.actual_net_spread.toFixed(2)}% NETO)
                    </span>
                </div>
            </div>
          </div>

          <div className="flex flex-col justify-between items-end gap-6 md:gap-0">
            <div className="text-right">
                <span className="text-[10px] font-black text-premium-accent uppercase tracking-widest block mb-1">Cash Proyectado por Ciclo</span>
                <span className="text-4xl font-black text-white tracking-tighter">
                    {((amount * result.actual_net_spread) / 100 * multiplier).toLocaleString(undefined, { maximumFractionDigits: 0 })} <span className="text-sm text-gray-500 font-mono">{currency}</span>
                </span>
            </div>
            <button 
                type="button"
                className={`w-full md:w-auto px-12 py-4 text-white text-[10px] font-black uppercase tracking-[0.3em] rounded shadow-2xl hover:scale-[1.02] active:scale-95 transition-all ${copied ? 'bg-premium-success' : 'bg-premium-accent'}`}
                onClick={handleCopySuggestedPrices}
            >
                {copied ? '✓ Precios Copiados' : 'Copiar Precios Sugeridos'}
            </button>
          </div>
      </div>
    </div>
  );
};

export default BenefitCalculator;
