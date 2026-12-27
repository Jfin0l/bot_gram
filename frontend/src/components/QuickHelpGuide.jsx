const STEPS = [
  {
    num: '1',
    title: 'Elige tu mercado y par',
    desc: 'Selecciona BINANCE o BYBIT y la moneda fiat que operas (USDT-COP, USDT-VES, USDT-ARS o USDT-CLP).',
  },
  {
    num: '2',
    title: 'Define capital, ganancia y costos reales',
    desc: 'Indica cuánto vas a rotar, tu margen neto deseado y aplica un preset real de costos (comisión del exchange + impuestos bancarios como 4x1000).',
  },
  {
    num: '3',
    title: 'Revisa tu Posición (#) y copia precios',
    desc: 'Apunta idealmente entre #5 y #15 para rotar rápido sin desgastarte peleando centavos con los bots del Top 1. Luego pulsa "Copiar Precios Sugeridos".',
  },
];

const QuickHelpGuide = () => {
  return (
    <details className="fm-guide glass-card border-blue-500/20 bg-blue-500/5 overflow-hidden">
      <summary className="fm-guide-summary px-5 py-4 cursor-pointer select-none flex items-center gap-2.5 text-sm font-bold text-white hover:bg-white/5 transition-colors focus:outline-none focus-visible:ring-2 focus-visible:ring-premium-accent">
        <span className="fm-guide-chevron inline-block text-premium-accent" aria-hidden="true">
          ▾
        </span>
        <span>🧭 ¿Cómo usar esta herramienta? (Guía rápida en 3 pasos)</span>
        <span className="ml-auto text-[11px] font-semibold text-blue-300/80 hidden sm:inline">
          Clic para desplegar / ocultar
        </span>
      </summary>

      <div className="px-5 pb-5 pt-2 border-t border-white/10">
        <ol className="grid grid-cols-1 md:grid-cols-3 gap-4">
          {STEPS.map((step) => (
            <li
              key={step.num}
              className="p-4 rounded-xl bg-black/30 border border-white/10 flex flex-col gap-2"
            >
              <div className="flex items-center gap-2.5">
                <span className="w-6 h-6 rounded-full bg-premium-accent/20 border border-premium-accent/50 text-premium-accent text-xs font-black flex items-center justify-center flex-none">
                  {step.num}
                </span>
                <span className="text-xs font-extrabold text-white uppercase tracking-wide">
                  Paso {step.num}: {step.title}
                </span>
              </div>
              <p className="text-xs text-gray-300 leading-relaxed">{step.desc}</p>
            </li>
          ))}
        </ol>
      </div>
    </details>
  );
};

export default QuickHelpGuide;
