const MerchantLeaderboard = ({ merchants = [], strategyData = null, currency = 'COP' }) => {
  const marketBlock =
    strategyData && strategyData.status === 'strategy_ok' && Array.isArray(strategyData.market_block)
      ? strategyData.market_block
      : [];
  const recommendedPos = strategyData?.result?.recommended_pos ?? null;

  // Índice rápido para cruzar si un competidor del bloque aparece en el registro de automatización
  const merchantByName = new Map();
  for (const m of merchants) {
    if (m?.nickname) {
      merchantByName.set(String(m.nickname).toLowerCase(), m);
    }
  }

  // Competidores directos: ventana inmediata alrededor de la posición objetivo (hasta 5 filas centradas)
  const targetIdx = marketBlock.findIndex((row) => row.is_target);
  const directSlice =
    targetIdx >= 0
      ? marketBlock.slice(Math.max(0, targetIdx - 2), Math.min(marketBlock.length, targetIdx + 3))
      : marketBlock.slice(0, 5);

  const fmtPrice = (val) =>
    Number(val).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 });

  return (
    <div className="flex flex-col gap-6 p-6 glass-card w-full border-white/10">
      <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-2 border-b border-white/10 pb-4">
        <div>
          <h3 className="text-sm font-extrabold text-white uppercase tracking-wider">
            👥 Competidores Directos alrededor de tu Posición {recommendedPos ? `(#${recommendedPos})` : ''}
          </h3>
          <p className="text-xs text-gray-400 mt-1">
            Comerciantes con los que competirás mano a mano justo arriba y abajo de tu precio sugerido.
          </p>
        </div>
        {recommendedPos && (
          <span className="self-start sm:self-center text-[11px] font-bold px-3 py-1 rounded-full bg-premium-accent/15 border border-premium-accent/40 text-blue-200">
            Zona analizada: POS #{directSlice[0]?.pos} – #{directSlice[directSlice.length - 1]?.pos}
          </span>
        )}
      </div>

      {/* Bloque 1: Competidores directos en la vecindad de la posición calculada */}
      {directSlice.length > 0 ? (
        <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-3">
          {directSlice.map((row) => {
            const buyIntel = merchantByName.get(String(row.buy?.merchant || '').toLowerCase());
            const sellIntel = merchantByName.get(String(row.sell?.merchant || '').toLowerCase());
            const relationLabel = row.is_target
              ? 'Tu posición sugerida'
              : recommendedPos && row.pos < recommendedPos
              ? 'Arriba de ti (más agresivo)'
              : 'Debajo de ti (más lento)';

            return (
              <div
                key={`direct-${row.pos}`}
                className={`p-4 rounded-xl border transition-colors flex flex-col gap-2.5 ${
                  row.is_target
                    ? 'bg-premium-accent/15 border-premium-accent/60'
                    : 'bg-white/3 border-white/10 hover:bg-white/5'
                }`}
              >
                <div className="flex items-center justify-between gap-2">
                  <span className={`text-xs font-black font-mono ${row.is_target ? 'text-premium-accent' : 'text-white'}`}>
                    POS #{row.pos}
                  </span>
                  <span
                    className={`text-[10px] font-bold px-2 py-0.5 rounded ${
                      row.is_target
                        ? 'bg-premium-accent text-white'
                        : recommendedPos && row.pos < recommendedPos
                        ? 'bg-amber-500/15 text-amber-300'
                        : 'bg-white/10 text-gray-300'
                    }`}
                  >
                    {relationLabel}
                  </span>
                </div>

                <div className="text-xs space-y-1.5">
                  <div className="flex items-center justify-between gap-2">
                    <span className="text-gray-400">Compra:</span>
                    <span className="font-mono font-bold text-white">
                      {fmtPrice(row.buy.price)} {currency}
                    </span>
                  </div>
                  <div className="flex items-center justify-between gap-2 text-[11px]">
                    <span title={row.buy.merchant} className="text-gray-300 truncate max-w-[165px]">
                      {row.buy.merchant}
                    </span>
                    {buyIntel && (
                      <span className="text-[10px] font-bold px-1.5 py-0.5 rounded bg-white/10 text-blue-200">
                        {buyIntel.classification} ({buyIntel.automation_score}%)
                      </span>
                    )}
                  </div>

                  <div className="border-t border-white/5 pt-1.5 flex items-center justify-between gap-2">
                    <span className="text-gray-400">Venta:</span>
                    <span className="font-mono font-semibold text-gray-200">
                      {fmtPrice(row.sell.price)} {currency}
                    </span>
                  </div>
                  <div className="flex items-center justify-between gap-2 text-[11px]">
                    <span title={row.sell.merchant} className="text-gray-400 truncate max-w-[165px]">
                      {row.sell.merchant}
                    </span>
                    {sellIntel && (
                      <span className="text-[10px] font-bold px-1.5 py-0.5 rounded bg-white/10 text-blue-200">
                        {sellIntel.classification} ({sellIntel.automation_score}%)
                      </span>
                    )}
                  </div>
                </div>
              </div>
            );
          })}
        </div>
      ) : (
        <div className="text-gray-400 text-xs italic py-2">
          Cuando la calculadora encuentre una posición viable en el libro, aquí verás los competidores directos arriba y abajo de tu precio.
        </div>
      )}

      {/* Bloque 2: Perfiles con mayor señal de automatización detectados en el mercado */}
      <div className="pt-4 border-t border-white/10">
        <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-1 mb-3">
          <h4 className="text-xs font-bold text-gray-300 uppercase tracking-wider">
            🤖 Radar de Automatización (Bots vs. Humanos Activos)
          </h4>
          <span className="text-[11px] text-gray-500">
            Score alto = cambia precios con mucha frecuencia (posible bot).
          </span>
        </div>

        <div className="grid grid-cols-1 md:grid-cols-2 gap-3">
          {merchants.length === 0 ? (
            <div className="text-gray-500 text-xs italic py-2">Escaneando participantes activos...</div>
          ) : (
            merchants.map((m, i) => {
              const isBotLike = m.classification === 'BOT' || m.classification === 'ALTA' || m.automation_score > 70;
              return (
                <div
                  key={`${m.nickname}-${i}`}
                  className="flex items-center justify-between p-3 rounded-xl bg-white/3 border border-white/5 hover:bg-white/5 transition-colors"
                >
                  <div className="flex flex-col min-w-0">
                    <span
                      title={m.nickname}
                      className={`text-xs font-bold tracking-tight truncate max-w-[200px] ${
                        isBotLike ? 'text-premium-accent' : 'text-white'
                      }`}
                    >
                      {m.nickname}
                    </span>
                    <div className="flex items-center gap-2 mt-1">
                      <span
                        className={`px-1.5 py-0.5 rounded text-[9px] font-black uppercase ${
                          isBotLike
                            ? 'bg-premium-danger/20 text-premium-danger'
                            : 'bg-premium-success/20 text-premium-success'
                        }`}
                      >
                        {m.classification}
                      </span>
                      <span className="text-[10px] text-gray-400 font-mono">
                        Automatización: {m.automation_score}%
                      </span>
                    </div>
                  </div>

                  <div className="flex items-center gap-1" aria-label={`Nivel ${m.automation_score}%`}>
                    {[...Array(5)].map((_, idx) => (
                      <div
                        key={idx}
                        className={`w-1.5 h-3.5 rounded-[1px] ${
                          idx < m.automation_score / 20 ? 'bg-premium-accent' : 'bg-white/10'
                        }`}
                      />
                    ))}
                  </div>
                </div>
              );
            })
          )}
        </div>
      </div>
    </div>
  );
};

export default MerchantLeaderboard;
