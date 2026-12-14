import React from 'react';
import { motion } from 'framer-motion';

const DepthWalls = ({ walls = [] }) => {
  // Encontrar el volumen máximo para escalar barras (evitar NaN)
  const maxVol = Math.max(...walls.map(w => Number(w.volume) || 0), 1000);

  return (
    <div className="flex flex-col p-6 glass-card w-full">
      <h3 className="text-gray-400 text-sm font-medium mb-6 tracking-wider uppercase">Muros de Liquidez (Alta Frecuencia)</h3>
      
      <div className="space-y-4">
        {walls.length === 0 ? (
          <div className="text-gray-600 text-xs italic py-4">No significant liquidity walls detected...</div>
        ) : (
          walls.map((wall, i) => (
            <motion.div 
              key={`${wall.merchant}-${i}`}
              initial={{ opacity: 0, x: -10 }}
              animate={{ opacity: 1, x: 0 }}
              transition={{ delay: i * 0.1 }}
              className="flex flex-col relative"
            >
              <div className="flex justify-between items-end mb-1 z-10">
                <div className="flex flex-col">
                  <span className={`text-[10px] font-bold ${wall.side === 'buy' ? 'text-premium-success' : 'text-premium-danger'} uppercase`}>
                    {wall.side.toUpperCase()} WALL @ {wall.price.toLocaleString()}
                  </span>
                  <span title={wall.merchant} className="text-xs text-white font-medium truncate max-w-[220px]">{wall.merchant}</span>
                </div>
                <div className="flex flex-col items-end">
                  <span className="text-sm font-bold text-white">{(wall.volume / 1000).toFixed(1)}k <span className="text-gray-500 text-[10px]">USDT</span></span>
                </div>
              </div>
              
              <div className="w-full bg-white/5 h-6 rounded-md overflow-hidden relative">
                <motion.div 
                  className={`h-full absolute left-0 top-0 ${wall.side === 'buy' ? 'bg-emerald-600/20' : 'bg-rose-600/20'}`}
                  initial={{ width: 0 }}
                  animate={{ width: `${(wall.volume / maxVol) * 100}%` }}
                />
                <div 
                  className={`h-full absolute left-0 top-0 border-r-2 ${wall.side === 'buy' ? 'border-premium-success' : 'border-premium-danger'}`}
                  style={{ width: `${(wall.volume / maxVol) * 100}%` }}
                />
              </div>
            </motion.div>
          ))
        )}
      </div>
      
      <div className="mt-6 pt-4 border-t border-white/5 flex items-center justify-between">
        <div className="flex items-center gap-2">
           <div className="w-2 h-2 rounded-full bg-premium-success shadow-[0_0_5px_rgba(16,185,129,0.5)]"></div>
           <span className="text-[10px] text-gray-500 font-bold uppercase">Estado de Liquidez: Normal</span>
        </div>
        <span className="text-[9px] text-gray-600 font-mono">Detección: &gt;3 STD-DEV</span>
      </div>
    </div>
  );
};

export default DepthWalls;
