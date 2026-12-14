import React from 'react';
import { motion } from 'framer-motion';

const VolumeFlow = ({ buy_pressure = 0, sell_pressure = 0, delta_surplus = 0 }) => {
  // Relative Scaling: We compare both to find the dominant side
  const total = buy_pressure + sell_pressure;
  const buyPct = total > 0 ? (buy_pressure / total) * 100 : 0;
  const sellPct = total > 0 ? (sell_pressure / total) * 100 : 0;
  
  // Normalize delta_surplus to something visually reasonable (-100 to 100)
  const normalizedDelta = Math.max(-100, Math.min(100, delta_surplus));
  const isPositive = normalizedDelta > 0;

  const formatVolume = (val) => {
    if (val >= 1000) return `${(val / 1000).toFixed(1)}k`;
    return val.toFixed(0);
  };

  return (
    <div className="flex flex-col p-6 glass-card w-full max-w-lg">
      <h3 className="text-gray-400 text-sm font-medium mb-6 tracking-wider uppercase">Dinámica de Flujo de Volumen</h3>
      
      {/* Buy Pressure Bar */}
      <div className="mb-6">
        <div className="flex justify-between items-center mb-2">
          <div className="flex flex-col">
            <span className="text-xs font-semibold text-gray-500 uppercase tracking-tight">Presión de Compra</span>
            <span className="text-[10px] text-gray-600 font-mono">Rotación Total: {formatVolume(buy_pressure)} USDT</span>
          </div>
          <span className="text-sm font-bold text-premium-success">{buyPct.toFixed(1)}%</span>
        </div>
        <div className="w-full bg-white/5 h-2.5 rounded-full overflow-hidden">
          <motion.div 
            className="h-full bg-gradient-to-r from-emerald-600/60 to-premium-success rounded-full"
            initial={{ width: 0 }}
            animate={{ width: `${buyPct}%` }}
            transition={{ type: 'spring', bounce: 0.2, duration: 1 }}
          />
        </div>
      </div>

      {/* Sell Pressure Bar */}
      <div className="mb-10">
        <div className="flex justify-between items-center mb-2">
          <div className="flex flex-col">
            <span className="text-xs font-semibold text-gray-500 uppercase tracking-tight">Presión de Venta</span>
            <span className="text-[10px] text-gray-600 font-mono">Rotación Total: {formatVolume(sell_pressure)} USDT</span>
          </div>
          <span className="text-sm font-bold text-premium-danger">{sellPct.toFixed(1)}%</span>
        </div>
        <div className="w-full bg-white/5 h-2.5 rounded-full overflow-hidden">
          <motion.div 
            className="h-full bg-gradient-to-r from-rose-600/60 to-premium-danger rounded-full"
            initial={{ width: 0 }}
            animate={{ width: `${sellPct}%` }}
            transition={{ type: 'spring', bounce: 0.2, duration: 1 }}
          />
        </div>
      </div>

      {/* Delta Surplus Visualization */}
      <div className="pt-6 border-t border-white/10">
        <div className="flex justify-between items-center mb-4">
          <div className="flex items-center gap-2">
            <span className="text-xs font-bold text-gray-400 uppercase tracking-widest">Superávit Delta (Rotación Neta)</span>
            <span className="relative group inline-flex items-center">
              <button
                type="button"
                aria-label="Explicación de Superávit Delta"
                title="Diferencia neta entre el volumen rotado de compra y el de venta (Compra - Venta). Positivo (+): domina presión compradora; Negativo (-): domina presión vendedora."
                className="w-4 h-4 rounded-full border border-white/20 text-[10px] font-black text-gray-400 hover:text-white hover:border-premium-accent flex items-center justify-center cursor-help focus:outline-none"
              >
                ?
              </button>
              <span
                role="tooltip"
                className="pointer-events-none opacity-0 group-hover:opacity-100 group-focus-within:opacity-100 transition-opacity absolute bottom-full left-1/2 -translate-x-1/2 mb-2 w-64 p-3 rounded-lg bg-[#131314] border border-white/15 text-[11px] font-normal normal-case tracking-normal text-gray-300 shadow-2xl z-30"
              >
                Diferencia neta entre el volumen rotado de compra y el de venta (Compra − Venta). Positivo (+): domina presión compradora; Negativo (−): domina presión vendedora.
              </span>
            </span>
          </div>
          <span className={`text-lg font-black ${isPositive ? 'text-premium-success' : 'text-premium-danger'}`}>
            {isPositive ? '+' : ''}{delta_surplus.toFixed(2)} USDT
          </span>
        </div>
        
        <div className="relative w-full h-8 bg-white/3 rounded-lg overflow-hidden flex items-center shadow-inner">
          <div className="absolute left-1/2 top-0 bottom-0 w-[2px] bg-white/10 z-10" />
          
          <motion.div 
            className={`h-full absolute ${isPositive ? 'left-1/2' : 'right-1/2'}`}
            initial={{ width: 0 }}
            animate={{ 
              width: `${Math.min(50, Math.abs(normalizedDelta) / 2)}%`,
              backgroundColor: isPositive ? 'rgba(16, 185, 129, 0.4)' : 'rgba(239, 68, 68, 0.4)' 
            }}
            transition={{ type: 'spring', damping: 15 }}
          />
          <div className={`h-full w-[2px] absolute ${isPositive ? 'left-1/2' : 'right-1/2'} ${isPositive ? 'bg-premium-success' : 'bg-premium-danger'} z-20`}
               style={{ transform: isPositive ? `translateX(${Math.min(2500, Math.abs(normalizedDelta)*10)}%)` : `translateX(-${Math.min(2500, Math.abs(normalizedDelta)*10)}%)` }}
          >
            <div className="absolute -top-1 -left-1 w-2 h-2 rounded-full border border-white/20 bg-inherit" />
          </div>
        </div>
        <div className="flex justify-between mt-2 text-[10px] text-gray-600 font-mono tracking-tighter">
          <span>ALTA PRESIÓN VENTA</span>
          <span className="text-white/20">NEUTRAL</span>
          <span>ALTA PRESIÓN COMPRA</span>
        </div>
      </div>
    </div>
  );
};

export default VolumeFlow;
