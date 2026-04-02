import React from 'react';

const MerchantLeaderboard = ({ merchants = [] }) => {
  return (
    <div className="flex flex-col p-6 glass-card w-full">
      <h3 className="text-gray-400 text-sm font-medium mb-6 tracking-wider uppercase">Análisis de Comerciantes (Alpha)</h3>
      
      <div className="space-y-4">
        {merchants.length === 0 ? (
          <div className="text-gray-600 text-[10px] italic py-4">Escaneando participantes activos...</div>
        ) : (
          merchants.map((m, i) => (
            <div key={`${m.nickname}-${i}`} className="flex items-center justify-between p-3 rounded-lg bg-white/3 border border-white/5 hover:bg-white/5 transition-colors">
              <div className="flex flex-col">
                <span className={`text-xs font-black tracking-tight ${m.automation_score > 70 ? 'text-premium-accent' : 'text-white'}`}>
                  {m.nickname.length > 20 ? m.nickname.substring(0, 18) + '...' : m.nickname}
                </span>
                <div className="flex items-center gap-2 mt-1">
                  <span className={`px-1.5 py-0.5 rounded-[4px] text-[8px] font-black uppercase ${m.classification === 'BOT' ? 'bg-premium-danger/20 text-premium-danger' : 'bg-premium-success/20 text-premium-success'}`}>
                    {m.classification}
                  </span>
                  <span className="text-[9px] text-gray-500 font-mono">PROBABILIDAD: {m.automation_score}%</span>
                </div>
              </div>
              
              <div className="flex flex-col items-end">
                <div className="flex items-center gap-1.5">
                  {[...Array(5)].map((_, idx) => (
                    <div 
                      key={idx} 
                      className={`w-1.5 h-3 rounded-[1px] ${idx < (m.automation_score / 20) ? 'bg-premium-accent' : 'bg-white/10'}`}
                    />
                  ))}
                </div>
              </div>
            </div>
          ))
        )}
      </div>
      
      <div className="mt-8 text-[9px] text-gray-700 font-bold uppercase tracking-widest text-center border-t border-white/3 pt-4">
        Motor de Rastreo de Automatización v3.2
      </div>
    </div>
  );
};

export default MerchantLeaderboard;
