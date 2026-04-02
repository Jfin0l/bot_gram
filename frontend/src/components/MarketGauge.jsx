import React from 'react';
import { motion } from 'framer-motion';

const MarketGauge = ({ mpi = 0 }) => {
  // Normalize mpi to range [0, 100]
  const value = Math.min(100, Math.max(0, mpi));
  const rotation = (value / 100) * 180 - 90; // Rotate from -90 to 90 deg

  const getColor = (v) => {
    if (v >= 70) return '#10b981'; // Success Green
    if (v >= 40) return '#f59e0b'; // Warning Orange
    return '#ef4444'; // Danger Red
  };

  return (
    <div className="flex flex-col items-center justify-center p-6 glass-card w-full max-w-sm">
      <h3 className="text-gray-400 text-sm font-medium mb-4 tracking-wider uppercase">Índice de Pulso de Mercado (MPI)</h3>
      <div className="relative w-48 h-24 overflow-hidden mb-4">
        {/* Semi-Circle Background */}
        <div className="absolute top-0 left-0 w-48 h-48 border-[12px] border-white/5 rounded-full"></div>
        
        {/* Needle Container */}
        <motion.div 
          className="absolute bottom-0 left-1/2 w-1 h-24 origin-bottom -translate-x-1/2"
          animate={{ rotate: rotation }}
          transition={{ type: 'spring', stiffness: 60, damping: 10 }}
        >
          <div className="w-full h-full bg-premium-accent rounded-full shadow-[0_0_15px_rgba(59,130,246,0.8)]"></div>
        </motion.div>
        
        {/* Center Point */}
        <div className="absolute bottom-[-10px] left-1/2 -translate-x-1/2 w-6 h-6 bg-premium-dark border-4 border-white/20 rounded-full z-10"></div>
      </div>
      
      <div className="flex flex-col items-center">
        <motion.span 
          key={value}
          initial={{ opacity: 0, scale: 0.8 }}
          animate={{ opacity: 1, scale: 1 }}
          className="text-5xl font-bold tracking-tighter"
          style={{ color: getColor(value) }}
        >
          {value.toFixed(1)}
        </motion.span>
        <span className="text-xs text-gray-500 mt-1 font-semibold">PUNTUACIÓN 0-100</span>
      </div>
    </div>
  );
};

export default MarketGauge;
