import React from 'react';
import { motion } from 'framer-motion';

const VolumeFlow = ({ buy_pressure = 0, sell_pressure = 0, delta_surplus = 0 }) => {
  // Normalize delta_surplus to something visually reasonable (-100 to 100)
  const normalizedDelta = Math.max(-100, Math.min(100, delta_surplus));
  const isPositive = normalizedDelta > 0;

  return (
    <div className="flex flex-col p-6 glass-card w-full max-w-lg">
      <h3 className="text-gray-400 text-sm font-medium mb-6 tracking-wider uppercase">Volume Flow Dynamics</h3>
      
      {/* Buy Pressure Bar */}
      <div className="mb-6">
        <div className="flex justify-between items-center mb-2">
          <span className="text-xs font-semibold text-gray-500 uppercase tracking-tight">Buy Pressure</span>
          <span className="text-sm font-bold text-premium-success">{buy_pressure.toFixed(1)} BUYS</span>
        </div>
        <div className="w-full bg-white/5 h-2 rounded-full overflow-hidden">
          <motion.div 
            className="h-full bg-gradient-to-r from-emerald-600 to-premium-success rounded-full"
            initial={{ width: 0 }}
            animate={{ width: `${Math.min(100, buy_pressure)}%` }}
            transition={{ duration: 0.8 }}
          />
        </div>
      </div>

      {/* Sell Pressure Bar */}
      <div className="mb-10">
        <div className="flex justify-between items-center mb-2">
          <span className="text-xs font-semibold text-gray-500 uppercase tracking-tight">Sell Pressure</span>
          <span className="text-sm font-bold text-premium-danger">{sell_pressure.toFixed(1)} SELLS</span>
        </div>
        <div className="w-full bg-white/5 h-2 rounded-full overflow-hidden">
          <motion.div 
            className="h-full bg-gradient-to-r from-rose-600 to-premium-danger rounded-full"
            initial={{ width: 0 }}
            animate={{ width: `${Math.min(100, sell_pressure)}%` }}
            transition={{ duration: 0.8 }}
          />
        </div>
      </div>

      {/* Delta Surplus Visualization (Horizontal Bar from Center) */}
      <div className="pt-6 border-t border-white/10">
        <div className="flex justify-between items-center mb-4">
          <span className="text-xs font-bold text-gray-400 uppercase tracking-widest">Delta Surplus</span>
          <span className={`text-lg font-black ${isPositive ? 'text-premium-success' : 'text-premium-danger'}`}>
            {isPositive ? '+' : ''}{delta_surplus.toFixed(2)}
          </span>
        </div>
        
        <div className="relative w-full h-8 bg-white/3 rounded-lg overflow-hidden flex items-center">
          {/* Vertical Middle Line */}
          <div className="absolute left-1/2 top-0 bottom-0 w-[2px] bg-white/10 z-10" />
          
          <motion.div 
            className={`h-full absolute ${isPositive ? 'left-1/2' : 'right-1/2'}`}
            initial={{ width: 0 }}
            animate={{ 
              width: `${Math.abs(normalizedDelta) / 2}%`,
              backgroundColor: isPositive ? 'rgba(16, 185, 129, 0.4)' : 'rgba(239, 68, 68, 0.4)' 
            }}
            transition={{ type: 'spring', damping: 15 }}
          />
          <div className={`h-1 w-[4px] absolute rounded-full ${isPositive ? 'left-1/2' : 'right-1/2'} ${isPositive ? 'bg-premium-success' : 'bg-premium-danger'} z-20`}
               style={{ transform: isPositive ? `translateX(${Math.abs(normalizedDelta)/2}%)` : `translateX(-${Math.abs(normalizedDelta)/2}%)` }}
          />
        </div>
        <div className="flex justify-between mt-2 text-[10px] text-gray-600 font-mono tracking-tighter">
          <span>HIGH SELL PRESSURE</span>
          <span>NEUTRAL</span>
          <span>HIGH BUY PRESSURE</span>
        </div>
      </div>
    </div>
  );
};

export default VolumeFlow;
