import { useState, useEffect, useRef, useId } from 'react';
import { motion, AnimatePresence } from 'framer-motion';

const COST_PRESETS = [
  { id: 'binance_maker', label: 'Binance Maker (0.32%)', value: 0.32 },
  { id: 'binance_4x1000', label: 'Binance + 4x1000 (0.72%)', value: 0.72 },
  { id: 'bybit_maker', label: 'Bybit Maker (0.00%)', value: 0.0 },
  { id: 'custom', label: 'Personalizado', value: null },
];

function getUtcMinus5Schedule(date = new Date()) {
  let hour = 0;
  let timeLabel = '--:--';
  try {
    const parts = new Intl.DateTimeFormat('en-US', {
      timeZone: 'America/Bogota',
      hour: '2-digit',
      minute: '2-digit',
      hour12: false,
    }).formatToParts(date);
    const hh = parts.find((p) => p.type === 'hour')?.value || '00';
    const mm = parts.find((p) => p.type === 'minute')?.value || '00';
    hour = Number(hh) % 24;
    timeLabel = `${String(hour).padStart(2, '0')}:${mm}`;
  } catch {
    const utcMs = date.getTime() - 5 * 60 * 60 * 1000;
    const d = new Date(utcMs);
    hour = d.getUTCHours();
    const mm = String(d.getUTCMinutes()).padStart(2, '0');
    timeLabel = `${String(hour).padStart(2, '0')}:${mm}`;
  }

  // Ventana de Margen Amplio: 22:00 – 06:59 UTC-5
  if (hour >= 22 || hour < 7) {
    return {
      timeLabel,
      tone: 'emerald',
      badge: '🟢 Ventana de Margen Amplio (22:00–06:59 UTC-5)',
      headline: 'Menor presión de bots nocturnos y spreads habitualmente más amplios.',
      advice:
        'Buen horario para buscar margen más cómodo. Ajusta los montos mínimos al ticket nocturno y fracciona lotes para mantener liquidez bancaria.',
    };
  }

  // Transición temprana: 07:00 – 07:59 UTC-5
  if (hour === 7) {
    return {
      timeLabel,
      tone: 'blue',
      badge: '🔵 Transición de Apertura (07:00–07:59 UTC-5)',
      headline: 'El libro empieza a llenarse y los spreads nocturnos comienzan a comprimirse.',
      advice:
        'Vigila tu posición con más frecuencia y fracciona tus lotes antes de que arranque la franja más competitiva.',
    };
  }

  // Franja Competitiva / Guerra de Precios: 08:00 – 21:59 UTC-5 (etiquetada 08:00–21:00)
  return {
    timeLabel,
    tone: 'amber',
    badge: '🟠 Franja Competitiva / Guerra de Precios (08:00–21:00 UTC-5)',
    headline: 'Alta densidad de comerciantes y bots ajustando centavos en el Top 1–5.',
    advice:
      'Prioriza rotación rápida: apunta a posiciones #5–#15, ajusta mínimos accesibles y fracciona lotes medianos en vez de publicar un solo bloque gigante.',
  };
}

function getDynamicScheduleBanner(schedule, strategyData) {
  const isFavorableHour = schedule.tone === 'emerald';
  const hasValid =
    strategyData &&
    strategyData.status !== 'not_found' &&
    strategyData.status !== 'error' &&
    strategyData.result;

  if (strategyData?.status === 'not_found') {
    return {
      ...schedule,
      tone: 'rose',
      liveBadge: '🔴 Spread Comprimido (Objetivo fuera del Top 50)',
      headline: isFavorableHour
        ? 'Buen horario UTC-5, pero el spread neto actual está comprimido por debajo de tu objetivo.'
        : 'Franja competitiva y spread comprimido: tu objetivo actual queda fuera del Top 50.',
      advice:
        'Reduce temporalmente tu ganancia deseada, revisa tus costos operativos o espera a que se abra el libro antes de publicar.',
    };
  }

  if (!hasValid) {
    return {
      ...schedule,
      liveBadge: '⏳ Sincronizando spread en vivo...',
    };
  }

  const netSpread = Number(strategyData.result.actual_net_spread);
  const pos = strategyData.result.recommended_pos;

  if (netSpread < 0.5) {
    return {
      ...schedule,
      tone: 'amber',
      liveBadge: `⚠️ Spread Comprimido (${netSpread.toFixed(2)}% neto)`,
      headline: isFavorableHour
        ? `Aunque es buena hora UTC-5, el spread neto actual está comprimido (${netSpread.toFixed(2)}% < 0.50%).`
        : `Spread neto comprimido (${netSpread.toFixed(2)}% < 0.50%) en franja competitiva.`,
      advice:
        'Evita entrar en guerra de precios en el Top 1–5. Reduce costos operativos o espera un ensanchamiento del spread antes de comprometer todo tu capital.',
    };
  }

  if (netSpread >= 0.9) {
    return {
      ...schedule,
      tone: 'emerald',
      liveBadge: `🔥 Ventana Activa (${netSpread.toFixed(2)}% neto en #${pos})`,
      headline: isFavorableHour
        ? `Ventana óptima confirmada: buen horario UTC-5 + spread neto activo (${netSpread.toFixed(2)}% ≥ 0.90%).`
        : `Ventana activa detectada (${netSpread.toFixed(2)}% neto ≥ 0.90%) incluso en franja competitiva.`,
      advice: `Buen momento para publicar alrededor de la posición #${pos} y capturar margen antes de que la competencia comprima el libro.`,
    };
  }

  return {
    ...schedule,
    liveBadge: `📊 Spread Moderado (${netSpread.toFixed(2)}% neto en #${pos})`,
  };
}

function HelpTip({ label, text }) {
  const [open, setOpen] = useState(false);
  const tipId = useId();
  const wrapperRef = useRef(null);

  useEffect(() => {
    if (!open) return undefined;
    const handleOutside = (e) => {
      if (wrapperRef.current && !wrapperRef.current.contains(e.target)) {
        setOpen(false);
      }
    };
    const handleKey = (e) => {
      if (e.key === 'Escape') setOpen(false);
    };
    document.addEventListener('mousedown', handleOutside);
    document.addEventListener('keydown', handleKey);
    return () => {
      document.removeEventListener('mousedown', handleOutside);
      document.removeEventListener('keydown', handleKey);
    };
  }, [open]);

  return (
    <span
      ref={wrapperRef}
      className="relative inline-flex items-center"
      onMouseEnter={() => setOpen(true)}
      onMouseLeave={() => setOpen(false)}
    >
      <button
        type="button"
        aria-label={`Ayuda sobre ${label}`}
        aria-expanded={open}
        aria-describedby={open ? tipId : undefined}
        onClick={() => setOpen((prev) => !prev)}
        onFocus={() => setOpen(true)}
        onBlur={(e) => {
          if (!wrapperRef.current?.contains(e.relatedTarget)) {
            setOpen(false);
          }
        }}
        className="w-4 h-4 rounded-full border border-white/25 bg-white/5 text-[10px] font-black text-gray-300 hover:text-white hover:border-premium-accent flex items-center justify-center cursor-help focus:outline-none focus-visible:ring-2 focus-visible:ring-premium-accent"
      >
        ?
      </button>
      {open && (
        <span
          id={tipId}
          role="tooltip"
          className="absolute bottom-full left-1/2 -translate-x-1/2 mb-2 w-64 sm:w-72 p-3 rounded-xl bg-zinc-950 border border-white/15 text-[11px] font-normal normal-case tracking-normal text-gray-200 leading-relaxed shadow-2xl z-40"
        >
          <strong className="text-white block mb-1">{label}</strong>
          {text}
        </span>
      )}
    </span>
  );
}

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
  setMultiplier,
}) => {
  const [copied, setCopied] = useState(false);
  const [customMode, setCustomMode] = useState(false);
  const [schedule, setSchedule] = useState(() => getUtcMinus5Schedule());
  const copyTimerRef = useRef(null);
  const opCostInputRef = useRef(null);

  useEffect(() => {
    const timer = setInterval(() => {
      setSchedule(getUtcMinus5Schedule());
    }, 60000);
    return () => {
      clearInterval(timer);
      if (copyTimerRef.current) clearTimeout(copyTimerRef.current);
    };
  }, []);

  const matchedPresetId = customMode
    ? 'custom'
    : COST_PRESETS.find((p) => p.value !== null && Math.abs(p.value - Number(opCost)) < 0.001)?.id || 'custom';

  const handleSelectPreset = (preset) => {
    if (preset.value === null) {
      setCustomMode(true);
      setTimeout(() => opCostInputRef.current?.focus(), 0);
      return;
    }
    setCustomMode(false);
    setOpCost(preset.value);
  };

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

  const dynamicBanner = getDynamicScheduleBanner(schedule, strategyData);

  const scheduleToneClasses =
    dynamicBanner.tone === 'emerald'
      ? 'border-emerald-500/30 bg-emerald-500/10 text-emerald-200'
      : dynamicBanner.tone === 'blue'
      ? 'border-blue-500/30 bg-blue-500/10 text-blue-200'
      : dynamicBanner.tone === 'rose'
      ? 'border-rose-500/35 bg-rose-500/10 text-rose-200'
      : 'border-amber-500/30 bg-amber-500/10 text-amber-200';

  const hasValidStrategy =
    strategyData && strategyData.status !== 'not_found' && strategyData.status !== 'error' && strategyData.result;

  const result = hasValidStrategy ? strategyData.result : null;
  const marketBlock = hasValidStrategy ? strategyData.market_block || [] : [];
  const calculation = hasValidStrategy ? strategyData.calculation : null;

  const projectedProfit = result ? ((amount * result.actual_net_spread) / 100) * multiplier : 0;

  return (
    <div className="flex flex-col gap-6 w-full">
      {/* Semáforo Dinámico de Horario Operativo (UTC-5) + Spread Neto Real */}
      <div className={`rounded-2xl border p-4 sm:p-5 flex flex-col md:flex-row md:items-center justify-between gap-3 ${scheduleToneClasses}`}>
        <div className="flex flex-col gap-1.5">
          <div className="flex flex-wrap items-center gap-2">
            <span className="text-xs font-extrabold uppercase tracking-wide">{dynamicBanner.badge}</span>
            <span className="text-[11px] font-mono px-2 py-0.5 rounded bg-black/30 text-white/90">
              Hora UTC-5: {dynamicBanner.timeLabel}
            </span>
            {dynamicBanner.liveBadge && (
              <span className="text-[11px] font-bold px-2.5 py-0.5 rounded-full bg-black/35 border border-white/15 text-white">
                {dynamicBanner.liveBadge}
              </span>
            )}
          </div>
          <p className="text-xs text-white/85 leading-relaxed">
            <strong>{dynamicBanner.headline}</strong> {dynamicBanner.advice}
          </p>
        </div>
      </div>

      {/* Cabecera Destacada: Posición Estimada y Rentabilidad */}
      <div className="grid grid-cols-1 lg:grid-cols-12 gap-4 items-stretch">
        <div className="lg:col-span-7 glass-card p-6 border-white/10 bg-white/5 flex flex-col justify-between">
          <div>
            <div className="flex items-center gap-2 mb-1">
              <h2 className="text-sm font-extrabold uppercase text-white tracking-wider">
                Calculadora de Posición y Rentabilidad Neta
              </h2>
              <HelpTip
                label="Posición estimada (#)"
                text="Es el lugar aproximado donde saldrá publicado tu anuncio en el libro P2P tras sumar tu margen neto deseado + tus costos operativos. Estar entre #5 y #15 suele dar buena rotación sin pelear centavo a centavo con los bots del Top 1."
              />
            </div>
            <p className="text-xs text-gray-400">
              Ajusta tu mercado, capital, costos reales y margen deseado para ver en qué lugar del libro competirías hoy.
            </p>
          </div>

          <div className="flex items-center gap-2 mt-4">
            <span className="relative flex h-2.5 w-2.5">
              <span
                className={`relative inline-flex rounded-full h-2.5 w-2.5 ${
                  isLoadingStrategy
                    ? 'bg-premium-warning animate-pulse'
                    : hasValidStrategy
                    ? 'bg-premium-success'
                    : 'bg-premium-danger'
                }`}
              />
            </span>
            <span className="text-xs font-semibold text-gray-300">
              {isLoadingStrategy
                ? 'Recalculando libro en tiempo real...'
                : hasValidStrategy
                ? `Posición viable encontrada en ${exchange.toUpperCase()} USDT-${currency}`
                : 'Ajusta el margen deseado o tus costos para entrar al Top 50'}
            </span>
          </div>
        </div>

        <div className="lg:col-span-5 glass-card p-6 border-premium-accent/30 bg-premium-accent/10 flex items-center justify-between gap-4">
          <div className="flex flex-col">
            <div className="flex items-center gap-1.5">
              <span className="text-[11px] font-bold text-blue-200 uppercase tracking-wider">
                Tu Posición Estimada
              </span>
              <HelpTip
                label="¿Por qué importa el #?"
                text="Mientras menor es el número (#), más arriba apareces y más rápido vendes/compras, pero con menor margen. Posiciones > #25 rotan mucho más lento."
              />
            </div>
            <span className="text-4xl font-black text-white tracking-tight mt-1">
              {result ? `#${result.recommended_pos}` : '—'}
            </span>
            <span className="text-[11px] text-blue-200/80 font-mono mt-1">
              {calculation ? `Spread bruto necesario: ${calculation.required_gross.toFixed(2)}%` : 'Esperando cálculo'}
            </span>
          </div>

          <div className="h-14 w-px bg-white/15" />

          <div className="flex flex-col items-end text-right">
            <span className="text-[11px] font-bold text-gray-300 uppercase tracking-wider">
              Ganancia Neta (x{multiplier})
            </span>
            <span
              className={`text-2xl sm:text-3xl font-black tracking-tight mt-1 ${
                projectedProfit >= 0 ? 'text-premium-success' : 'text-premium-danger'
              }`}
            >
              {result ? `${projectedProfit >= 0 ? '+' : ''}${projectedProfit.toLocaleString(undefined, { maximumFractionDigits: 0 })}` : '—'}
            </span>
            <span className="text-[11px] text-gray-300 font-mono mt-1">
              {result ? `${result.actual_net_spread.toFixed(2)}% neto · ${currency}` : currency}
            </span>
          </div>
        </div>
      </div>

      {/* Panel de Configuración (siempre visible para iterar rápido) */}
      <div className="glass-card p-6 border-white/10 bg-[#131314]/60 shadow-2xl flex flex-col gap-5">
        <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-12 gap-5 items-end">
          {/* Exchange */}
          <div className="flex flex-col gap-2 lg:col-span-2">
            <label className="text-[11px] font-bold text-gray-300 uppercase tracking-wider">Exchange</label>
            <div className="flex bg-black/50 rounded-lg p-1 border border-white/10">
              {['Binance', 'Bybit'].map((ex) => (
                <button
                  key={ex}
                  type="button"
                  onClick={() => onExchangeChange(ex)}
                  className={`flex-1 py-2 px-2 text-xs font-bold rounded-md transition-all uppercase ${
                    exchange === ex
                      ? 'bg-premium-accent text-white shadow-lg'
                      : 'text-gray-400 hover:text-white'
                  }`}
                >
                  {ex}
                </button>
              ))}
            </div>
          </div>

          {/* Capital de Trabajo */}
          <div className="flex flex-col gap-2 lg:col-span-3">
            <div className="flex items-center gap-1.5">
              <label htmlFor="calc-capital" className="text-[11px] font-bold text-gray-300 uppercase tracking-wider">
                Capital de Trabajo
              </label>
              <HelpTip
                label="Capital de Trabajo"
                text="Monto en moneda local que piensas rotar en cada ciclo. Sirve para estimar tu ganancia neta en dinero real; fraccionar lotes más pequeños suele acelerar la rotación."
              />
            </div>
            <div className="flex gap-2">
              <select
                aria-label="Moneda Fiat"
                value={currency}
                onChange={(e) => onCurrencyChange(e.target.value)}
                className="bg-black/50 border border-white/15 rounded-lg text-xs px-2.5 py-2.5 text-white outline-none focus:border-premium-accent font-bold"
              >
                {['COP', 'VES', 'ARS', 'CLP'].map((curr) => (
                  <option key={curr} value={curr} className="bg-[#131314]">
                    {curr}
                  </option>
                ))}
              </select>
              <input
                id="calc-capital"
                type="number"
                min="0"
                value={amount}
                onChange={(e) => setAmount(Number(e.target.value))}
                className="bg-black/50 border border-white/15 rounded-lg text-xs px-3 py-2.5 flex-1 outline-none focus:border-premium-accent text-white font-mono"
              />
            </div>
          </div>

          {/* Costo Operativo */}
          <div className="flex flex-col gap-2 lg:col-span-2">
            <div className="flex items-center gap-1.5">
              <label htmlFor="calc-opcost" className="text-[11px] font-bold text-rose-300 uppercase tracking-wider">
                Costos Operativos (%)
              </label>
              <HelpTip
                label="Costos Operativos (%)"
                text="Suma real de comisiones del exchange (compra + venta) e impuestos bancarios (ej. 4x1000 en Colombia = +0.40%). Bajar este costo te sube posiciones en el libro y acelera tus ventas."
              />
            </div>
            <input
              ref={opCostInputRef}
              id="calc-opcost"
              type="number"
              step="0.01"
              min="0"
              value={opCost}
              onChange={(e) => {
                setCustomMode(false);
                setOpCost(Number(e.target.value));
              }}
              className="bg-black/50 border border-rose-500/30 rounded-lg text-xs px-3 py-2.5 outline-none focus:border-rose-400 text-white font-mono"
            />
          </div>

          {/* Ganancia Neta Deseada */}
          <div className="flex flex-col gap-2 lg:col-span-5">
            <div className="flex items-center gap-1.5">
              <label htmlFor="calc-target" className="text-[11px] font-bold text-gray-300 uppercase tracking-wider">
                Ganancia Neta Deseada
              </label>
              <HelpTip
                label="Ganancia Neta Deseada"
                text="Porcentaje libre que buscas ganar por vuelta después de descontar tus costos. Pedir un % muy alto te aleja del Top 10 y hace más lenta la rotación; pedir un % realista te mantiene competitivo."
              />
            </div>
            <div className="flex gap-2">
              <select
                aria-label="Tipo de objetivo"
                value={targetType}
                onChange={(e) => setTargetType(e.target.value)}
                className="bg-black/50 border border-white/15 rounded-lg text-xs px-2.5 py-2.5 text-white outline-none font-bold"
              >
                <option value="percent">% Neto (&gt;N)</option>
                <option value="fixed">Precio Fijo</option>
              </select>
              <input
                id="calc-target"
                type="number"
                step="0.1"
                value={targetVal}
                onChange={(e) => setTargetVal(Number(e.target.value))}
                className="bg-black/50 border border-white/15 rounded-lg text-xs px-3 py-2.5 flex-1 outline-none focus:border-premium-accent text-white font-mono"
              />
              <div className="flex bg-black/50 rounded-lg p-0.5 border border-white/10" role="group" aria-label="Ciclos diarios">
                {[1, 2, 5].map((m) => (
                  <button
                    key={m}
                    type="button"
                    title={`Proyectar ${m} ciclo(s)`}
                    onClick={() => setMultiplier(m)}
                    className={`w-9 h-9 text-[11px] font-black rounded-md transition-all uppercase ${
                      multiplier === m
                        ? 'bg-premium-success text-white shadow-md'
                        : 'text-gray-400 hover:text-white'
                    }`}
                  >
                    x{m}
                  </button>
                ))}
              </div>
            </div>
          </div>
        </div>

        {/* Presets rápidos de costos operativos */}
        <div className="pt-4 border-t border-white/10 flex flex-col sm:flex-row sm:items-center justify-between gap-3">
          <span className="text-[11px] font-bold text-gray-400 uppercase tracking-wider">
            Presets rápidos de costos:
          </span>
          <div className="flex flex-wrap gap-2">
            {COST_PRESETS.map((preset) => {
              const isActive = matchedPresetId === preset.id;
              return (
                <button
                  key={preset.id}
                  type="button"
                  onClick={() => handleSelectPreset(preset)}
                  className={`px-3 py-1.5 rounded-lg text-xs font-semibold border transition-all ${
                    isActive
                      ? 'bg-premium-accent/20 border-premium-accent text-white shadow-sm'
                      : 'bg-white/5 border-white/10 text-gray-300 hover:bg-white/10 hover:text-white'
                  }`}
                >
                  {preset.label}
                </button>
              );
            })}
          </div>
        </div>
      </div>

      {/* Estados de carga / mercado ajustado / tabla de resultados */}
      {!strategyData ? (
        <div className="w-full p-14 glass-card flex flex-col items-center justify-center border-premium-accent/20 bg-premium-accent/5">
          <div className="w-10 h-10 border-4 border-premium-accent border-t-transparent rounded-full animate-spin mb-4" />
          <h3 className="text-lg font-black text-white uppercase tracking-wider">Sincronizando Libro P2P...</h3>
          <p className="text-gray-400 text-xs mt-2 text-center">
            Buscando el mejor punto de entrada para un spread del {targetVal}% neto tras costos ({opCost.toFixed(2)}%).
          </p>
        </div>
      ) : !hasValidStrategy ? (
        <div className="w-full p-10 glass-card border-premium-danger/30 bg-premium-danger/5 flex flex-col items-center gap-6">
          <div className="w-14 h-14 rounded-full bg-premium-danger/20 flex items-center justify-center border border-premium-danger/40">
            <span className="text-2xl">{strategyData.status === 'not_found' ? '⚖️' : '⚠️'}</span>
          </div>
          <div className="text-center max-w-2xl space-y-3">
            <h3 className="text-xl font-black text-white uppercase tracking-tight">
              {strategyData.status === 'not_found' ? 'Mercado muy Ajustado para ese Objetivo' : 'Fallo en Sincronización'}
            </h3>
            <p className="text-gray-300 text-sm leading-relaxed">
              {strategyData.status === 'not_found'
                ? `Para ganar ${targetVal}% neto con ${opCost.toFixed(2)}% de costos, tendrías que ubicarte más allá del anuncio #${strategyData.max_positions_scanned || 50}, donde casi no hay rotación.`
                : strategyData.message || 'No se pudo conectar con el motor de cálculo táctico.'}
            </p>
            {strategyData.status === 'not_found' && (
              <div className="p-3.5 bg-white/5 rounded-xl border border-white/10 text-xs text-gray-300">
                💡 <strong className="text-white">Consejo práctico:</strong> Prueba reducir tu ganancia deseada, usar el preset <strong>Bybit Maker (0.00%)</strong> o esperar a la ventana de margen amplio (22:00–06:59 UTC-5).
              </div>
            )}
          </div>
          <div className="flex flex-wrap gap-3 justify-center">
            <button
              type="button"
              onClick={() => setTargetVal(Number(Math.max(0.1, targetVal - 0.1).toFixed(2)))}
              className="px-6 py-2.5 bg-white/10 hover:bg-white/15 border border-white/15 rounded-xl text-xs font-bold text-white transition-all"
            >
              Bajar objetivo a {Math.max(0.1, targetVal - 0.1).toFixed(1)}%
            </button>
            <button
              type="button"
              onClick={() => window.location.reload()}
              className="px-6 py-2.5 bg-premium-danger/80 hover:bg-premium-danger text-white rounded-xl text-xs font-bold transition-all"
            >
              Reintentar
            </button>
          </div>
        </div>
      ) : (
        <>
          {/* Tabla Estilo Exchange Mirror */}
          <div className="glass-card overflow-hidden border-white/10 bg-white/3 shadow-xl">
            <div className="px-5 py-3.5 bg-[#131314]/80 border-b border-white/10 flex flex-wrap items-center justify-between gap-2">
              <span className="text-xs font-bold text-gray-300 uppercase tracking-wider">
                Libro Competitivo alrededor de tu Posición (#{result.recommended_pos})
              </span>
              <span className="text-[11px] text-gray-400">
                La fila resaltada en azul marca tu punto sugerido de publicación.
              </span>
            </div>
            <div className="overflow-x-auto">
              <table className="w-full text-left border-collapse">
                <thead className="bg-[#131314]/60">
                  <tr className="border-b border-white/10">
                    <th className="p-4 text-[10px] font-black text-gray-400 uppercase tracking-wider text-center">Pos</th>
                    <th className="p-4 text-[10px] font-black text-gray-400 uppercase tracking-wider">Compra (Merchant Vende)</th>
                    <th className="p-4 text-[10px] font-black text-gray-400 uppercase tracking-wider">Spread Neto</th>
                    <th className="p-4 text-[10px] font-black text-gray-400 uppercase tracking-wider text-right pr-6">Venta (Merchant Compra)</th>
                    <th className="p-4 text-[10px] font-black text-gray-400 uppercase tracking-wider">Ganancia (x{multiplier})</th>
                    <th className="p-4 text-[10px] font-black text-gray-400 uppercase tracking-wider">Referencia</th>
                  </tr>
                </thead>
                <tbody>
                  <AnimatePresence mode="popLayout">
                    {marketBlock.map((item) => {
                      const profit = ((amount * item.metrics.net_spread) / 100) * multiplier;
                      return (
                        <motion.tr
                          key={item.pos}
                          initial={{ opacity: 0 }}
                          animate={{ opacity: 1 }}
                          exit={{ opacity: 0 }}
                          className={`border-b border-white/5 transition-colors hover:bg-white/5 ${
                            item.is_target ? 'bg-premium-accent/15 border-l-4 border-l-premium-accent font-bold' : ''
                          }`}
                        >
                          <td className="p-4 text-center">
                            <span className={`text-xs font-black font-mono ${item.is_target ? 'text-premium-accent' : 'text-gray-400'}`}>
                              #{item.pos}
                            </span>
                          </td>

                          <td className="p-4">
                            <div className="flex flex-col">
                              <span className={`text-sm sm:text-base font-black tracking-tight ${item.is_target ? 'text-premium-accent' : 'text-white'}`}>
                                {item.buy.price.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}
                              </span>
                              <span
                                title={item.buy.merchant}
                                className="text-[10px] font-semibold text-gray-400 truncate max-w-[160px]"
                              >
                                {item.buy.merchant}
                              </span>
                            </div>
                          </td>

                          <td className="p-4">
                            <div className="flex flex-col">
                              <span className={`text-xs font-black ${item.metrics.net_spread > 0 ? 'text-premium-success' : 'text-premium-danger'}`}>
                                {item.metrics.net_spread > 0 ? '🟩' : '🟥'} {item.metrics.net_spread.toFixed(2)}% NETO
                              </span>
                              <span className="text-[10px] text-gray-400 font-mono">
                                Bruto: {item.metrics.gross_spread.toFixed(2)}%
                              </span>
                            </div>
                          </td>

                          <td className="p-4">
                            <div className="flex flex-col text-right pr-2">
                              <span className={`text-sm font-mono ${item.is_target ? 'text-white font-bold' : 'text-gray-300'}`}>
                                {item.sell.price.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}
                              </span>
                              <span
                                title={item.sell.merchant}
                                className={`text-[10px] font-semibold truncate max-w-[160px] ml-auto ${
                                  item.is_target ? 'text-premium-accent' : 'text-gray-500'
                                }`}
                              >
                                {item.sell.merchant}
                              </span>
                            </div>
                          </td>

                          <td className="p-4">
                            <div className="flex flex-col">
                              <span className={`text-sm sm:text-base font-black ${profit >= 0 ? 'text-premium-success' : 'text-premium-danger'}`}>
                                {profit >= 0 ? '+' : ''}
                                {profit.toLocaleString(undefined, { maximumFractionDigits: 0 })}
                              </span>
                              <span className="text-[10px] text-gray-500 font-mono">{currency}</span>
                            </div>
                          </td>

                          <td className="p-4">
                            <span
                              className={`text-[10px] font-black px-2.5 py-1 rounded border ${
                                item.is_target
                                  ? 'border-premium-accent text-premium-accent bg-premium-accent/10'
                                  : 'border-white/10 text-gray-400'
                              }`}
                            >
                              {item.is_target ? 'TU PUNTO' : 'COMPETENCIA'}
                            </span>
                          </td>
                        </motion.tr>
                      );
                    })}
                  </AnimatePresence>
                </tbody>
              </table>
            </div>
          </div>

          {/* Resumen táctico Final */}
          <div className="grid grid-cols-1 md:grid-cols-2 gap-6 p-6 sm:p-8 glass-card border-l-4 border-l-premium-success bg-gradient-to-r from-emerald-500/5 to-transparent">
            <div className="flex flex-col gap-3">
              <h3 className="text-xs font-black text-white uppercase tracking-widest opacity-90">
                Resumen de Supervivencia (Objetivo {targetVal}%)
              </h3>
              <div className="grid grid-cols-2 gap-4">
                <div className="flex flex-col">
                  <span className="text-[10px] text-gray-400 font-bold uppercase">Spread Bruto en POS #{result.recommended_pos}</span>
                  <span className="text-base font-bold text-white">{result.actual_gross_spread.toFixed(2)}%</span>
                </div>
                <div className="flex flex-col">
                  <span className="text-[10px] text-gray-400 font-bold uppercase">Costos Descontados</span>
                  <span className="text-base font-bold text-premium-danger">-{Number(opCost).toFixed(2)}%</span>
                </div>
                <div className="flex flex-col col-span-2 border-t border-white/10 pt-3">
                  <span className="text-[10px] text-gray-400 font-bold uppercase tracking-wider">Diagnóstico</span>
                  <span className={`text-lg font-black ${result.actual_net_spread > 0 ? 'text-premium-success' : 'text-premium-danger'}`}>
                    {result.actual_net_spread > 0 ? '✅ RENTABILIDAD CONFIRMADA' : '❌ ZONA DE PÉRDIDA'} ({result.actual_net_spread.toFixed(2)}% NETO)
                  </span>
                </div>
              </div>
            </div>

            <div className="flex flex-col justify-between items-start md:items-end gap-5">
              <div className="md:text-right">
                <span className="text-[11px] font-bold text-premium-accent uppercase tracking-wider block mb-1">
                  Cash Proyectado ({multiplier} {multiplier === 1 ? 'ciclo' : 'ciclos'})
                </span>
                <span className="text-3xl sm:text-4xl font-black text-white tracking-tighter">
                  {projectedProfit.toLocaleString(undefined, { maximumFractionDigits: 0 })}{' '}
                  <span className="text-sm text-gray-400 font-mono">{currency}</span>
                </span>
              </div>
              <button
                type="button"
                className={`w-full md:w-auto px-8 py-3.5 text-white text-xs font-black uppercase tracking-widest rounded-xl shadow-xl hover:scale-[1.02] active:scale-95 transition-all ${
                  copied ? 'bg-premium-success' : 'bg-premium-accent'
                }`}
                onClick={handleCopySuggestedPrices}
              >
                {copied ? '✓ Precios Copiados' : '📋 Copiar Precios Sugeridos'}
              </button>
            </div>
          </div>
        </>
      )}
    </div>
  );
};

export default BenefitCalculator;
