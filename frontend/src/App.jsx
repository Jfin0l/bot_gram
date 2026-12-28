import { useState, useRef, useEffect } from 'react';
import { useMarketStream, getStoredApiKey, consumeUrlToken, API_KEY_STORAGE_KEY } from './hooks/useMarketStream';
import MarketGauge from './components/MarketGauge';
import VolumeFlow from './components/VolumeFlow';
import DepthWalls from './components/DepthWalls';
import MerchantLeaderboard from './components/MerchantLeaderboard';
import BenefitCalculator from './components/BenefitCalculator';
import QuickHelpGuide from './components/QuickHelpGuide';

const TABS = [
  { id: 'calculator', label: 'Calculadora y Posición', subtitle: '¿En qué posición sale mi anuncio y cuánto gano neto?' },
  { id: 'radar', label: 'Radar Avanzado (Microestructura)', subtitle: 'MPI, Muros de Liquidez y Flujo Real de Mercado' },
];

function App() {
  const [activeTab, setActiveTab] = useState('calculator');
  const [exchange, setExchange] = useState('Binance');
  const [currency, setCurrency] = useState('COP');
  const [apiKey, setApiKey] = useState(() => getStoredApiKey());
  const [apiKeyInput, setApiKeyInput] = useState(apiKey);
  const [showKeyModal, setShowKeyModal] = useState(false);
  const tabRefs = useRef([]);

  useEffect(() => {
    const urlToken = consumeUrlToken();
    if (urlToken) {
      setApiKey(urlToken);
      setApiKeyInput(urlToken);
      setShowKeyModal(false);
    }
  }, []);

  // Lifted state for Strategy
  const [amount, setAmount] = useState(1000000);
  const [opCost, setOpCost] = useState(0.32);
  const [targetType, setTargetType] = useState('percent');
  const [targetVal, setTargetVal] = useState(1.0);
  const [multiplier, setMultiplier] = useState(1);

  const { data, strategyData, status, error, isLoadingStrategy, authRequired } = useMarketStream(
    currency,
    exchange,
    targetVal,
    opCost,
    apiKey
  );

  const handleSaveApiKey = (e) => {
    e.preventDefault();
    const cleaned = apiKeyInput.trim();
    if (!cleaned) return;
    try {
      window.localStorage.setItem(API_KEY_STORAGE_KEY, cleaned);
    } catch {
      // ignore storage errors
    }
    setApiKey(cleaned);
    setShowKeyModal(false);
  };

  const handleClearApiKey = () => {
    try {
      window.localStorage.removeItem(API_KEY_STORAGE_KEY);
    } catch {
      // ignore storage errors
    }
    setApiKey('');
    setApiKeyInput('');
    setShowKeyModal(true);
  };

  const handleTabKeyDown = (e, idx) => {
    if (e.key === 'ArrowRight' || e.key === 'ArrowLeft') {
      e.preventDefault();
      const nextIdx = e.key === 'ArrowRight'
        ? (idx + 1) % TABS.length
        : (idx - 1 + TABS.length) % TABS.length;
      setActiveTab(TABS[nextIdx].id);
      tabRefs.current[nextIdx]?.focus();
    } else if (e.key === 'Home') {
      e.preventDefault();
      setActiveTab(TABS[0].id);
      tabRefs.current[0]?.focus();
    } else if (e.key === 'End') {
      e.preventDefault();
      const lastIdx = TABS.length - 1;
      setActiveTab(TABS[lastIdx].id);
      tabRefs.current[lastIdx]?.focus();
    }
  };

  const isConnected = status === 'stable';
  const shouldShowModal = showKeyModal || authRequired;

  return (
    <div className="min-h-screen w-full bg-premium-dark text-white p-4 sm:p-6 md:p-10 lg:p-14 font-sans tracking-tight">
      {/* Header limpio con título, estado y gestión de API Key */}
      <header className="flex flex-col md:flex-row justify-between items-start md:items-center mb-8 gap-4 border-b border-white/10 pb-6">
        <div className="flex flex-col">
          <h1 className="text-3xl md:text-4xl font-extrabold tracking-tighter mb-1">
            FastMoney <span className="gradient-text">P2P v5.0</span>
          </h1>
          <p className="text-gray-400 text-sm font-medium">
            Calcula tu posición real en el libro y tu ganancia neta antes de publicar.
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-3">
          <div className="flex items-center gap-2.5 glass-card px-3.5 py-2 border-white/10 bg-white/5">
            <div
              className={`w-2 h-2 rounded-full ${
                isConnected
                  ? 'bg-premium-success shadow-[0_0_8px_rgba(16,185,129,0.6)]'
                  : 'bg-premium-danger animate-pulse'
              }`}
            />
            <span className="text-[11px] font-bold uppercase tracking-wider text-gray-300">
              {isConnected ? 'En vivo' : status.toUpperCase()}
            </span>
          </div>

          <button
            type="button"
            onClick={() => {
              setApiKeyInput(apiKey);
              setShowKeyModal(true);
            }}
            className="glass-card px-3.5 py-2 border-white/15 bg-white/5 hover:bg-white/10 transition text-xs font-semibold text-gray-200 focus:outline-none focus-visible:ring-2 focus-visible:ring-premium-accent"
          >
            🔑 Cambiar API Key / Cerrar sesión
          </button>
        </div>
      </header>

      {/* Barra superior de 2 pestañas accesibles */}
      <nav aria-label="Vistas del dashboard" className="mb-8">
        <div
          role="tablist"
          aria-label="Secciones principales de FastMoney"
          className="flex flex-nowrap overflow-x-auto gap-2 border-b border-white/10 pb-px"
        >
          {TABS.map((tab, idx) => {
            const isSelected = activeTab === tab.id;
            return (
              <button
                key={tab.id}
                ref={(el) => {
                  tabRefs.current[idx] = el;
                }}
                id={`tab-${tab.id}`}
                type="button"
                role="tab"
                aria-selected={isSelected}
                tabIndex={isSelected ? 0 : -1}
                onClick={() => setActiveTab(tab.id)}
                onKeyDown={(e) => handleTabKeyDown(e, idx)}
                className={`fm-tab flex-none px-5 py-3 text-sm font-bold rounded-t-xl transition-colors focus:outline-none focus-visible:ring-2 focus-visible:ring-premium-accent ${
                  isSelected
                    ? 'text-white bg-white/10'
                    : 'text-gray-400 hover:text-gray-200 hover:bg-white/5'
                }`}
              >
                {tab.id === 'calculator' ? '🧮 ' : '📡 '}
                {tab.label}
              </button>
            );
          })}
        </div>
      </nav>

      {/* Contenido Principal */}
      <main className="w-full">
        {/* Pestaña 1 (Por defecto): Calculadora y Posición */}
        <div
          role="tabpanel"
          id="panel-calculator"
          aria-labelledby="tab-calculator"
          hidden={activeTab !== 'calculator'}
        >
          {activeTab === 'calculator' && (
            <div className="flex flex-col gap-8">
              <QuickHelpGuide />

              <div className="w-full">
                <BenefitCalculator
                  strategyData={strategyData}
                  isLoadingStrategy={isLoadingStrategy}
                  exchange={exchange}
                  onExchangeChange={setExchange}
                  currency={currency}
                  onCurrencyChange={setCurrency}
                  amount={amount}
                  setAmount={setAmount}
                  opCost={opCost}
                  setOpCost={setOpCost}
                  targetType={targetType}
                  setTargetType={setTargetType}
                  targetVal={targetVal}
                  setTargetVal={setTargetVal}
                  multiplier={multiplier}
                  setMultiplier={setMultiplier}
                />
              </div>

              <section aria-label="Competidores en el libro" className="w-full">
                <MerchantLeaderboard
                  merchants={data?.merchants}
                  strategyData={strategyData}
                  currency={currency}
                />
              </section>
            </div>
          )}
        </div>

        {/* Pestaña 2: Radar Avanzado (Microestructura) */}
        <div
          role="tabpanel"
          id="panel-radar"
          aria-labelledby="tab-radar"
          hidden={activeTab !== 'radar'}
        >
          {activeTab === 'radar' && (
            <div className="flex flex-col gap-8">
              {/* Leyenda explicativa de los 3 módulos técnicos */}
              <section
                aria-label="Leyenda de indicadores de microestructura"
                className="glass-card p-6 border-white/10 bg-white/5"
              >
                <h2 className="text-sm font-extrabold uppercase tracking-wider text-white mb-3">
                  📡 Radar Avanzado — ¿Qué mide cada módulo? ({exchange.toUpperCase()} USDT-{currency})
                </h2>
                <div className="grid grid-cols-1 md:grid-cols-3 gap-4 text-xs text-gray-300 leading-relaxed">
                  <div className="p-3.5 rounded-xl bg-black/30 border border-white/5">
                    <span className="font-bold text-premium-accent block mb-1">1. MPI (Índice de Pulso de Mercado)</span>
                    Escala 0–100 que mide qué tan agresiva está la competencia (compresión de spread, cambios de precio y profundidad). Mientras más alto, más guerra de precios.
                  </div>
                  <div className="p-3.5 rounded-xl bg-black/30 border border-white/5">
                    <span className="font-bold text-emerald-400 block mb-1">2. Muros de Liquidez (DepthWalls)</span>
                    Detecta anuncios con capital anormalmente alto que actúan como techo o piso temporal del precio. Útil para no quedar atrapado detrás de un muro gigante.
                  </div>
                  <div className="p-3.5 rounded-xl bg-black/30 border border-white/5">
                    <span className="font-bold text-amber-400 block mb-1">3. Flujo Real (VolumeFlow)</span>
                    Mide el volumen que realmente rota (no solo lo publicado) y el Superávit Delta para ver si el mercado está absorbiendo más compras o más ventas.
                  </div>
                </div>
              </section>

              <div className="grid grid-cols-1 lg:grid-cols-2 gap-8 lg:gap-10">
                <div className="flex flex-col gap-8">
                  <div className="flex flex-col items-start">
                    <h3 className="text-xs font-black uppercase text-gray-400 tracking-[0.2em] mb-3">
                      Pulso de Inteligencia (MPI)
                    </h3>
                    <MarketGauge mpi={data?.mpi?.score} />
                  </div>

                  <div className="flex flex-col">
                    <h3 className="text-xs font-black uppercase text-gray-400 tracking-[0.2em] mb-3">
                      Muros de Liquidez
                    </h3>
                    <DepthWalls walls={data?.walls} />
                  </div>
                </div>

                <div className="flex flex-col gap-8">
                  <div className="flex flex-col">
                    <h3 className="text-xs font-black uppercase text-gray-400 tracking-[0.2em] mb-3">
                      Rotación Real de Mercado
                    </h3>
                    <VolumeFlow
                      buy_pressure={data?.volume_flow?.buy_pressure}
                      sell_pressure={data?.volume_flow?.sell_pressure}
                      delta_surplus={data?.volume_flow?.delta_surplus}
                    />
                  </div>
                </div>
              </div>
            </div>
          )}
        </div>
      </main>

      {/* Footer limpio */}
      <footer className="mt-14 w-full flex flex-col sm:flex-row justify-between items-start sm:items-center gap-4 border-t border-white/10 pt-6">
        <div className="flex items-center gap-8">
          <div className="flex flex-col">
            <span className="text-[10px] text-gray-500 uppercase font-bold tracking-wider mb-0.5">Última actualización</span>
            <span className="text-xs font-mono text-gray-300">
              {data?.timestamp ? new Date(data.timestamp).toLocaleTimeString() : 'SIN DATOS'}
            </span>
          </div>
          <div className="flex flex-col">
            <span className="text-[10px] text-gray-500 uppercase font-bold tracking-wider mb-0.5">Mercado activo</span>
            <span className="text-xs font-mono text-gray-300">
              {exchange.toUpperCase()} · USDT-{currency}
            </span>
          </div>
        </div>
        <span className="text-[10px] text-gray-500 font-bold uppercase tracking-widest">
          FASTMONEY P2P TERMINAL v5.0
        </span>
      </footer>

      {/* Modal de gestión de X-API-Key */}
      {shouldShowModal && (
        <div
          role="dialog"
          aria-modal="true"
          aria-labelledby="apikey-modal-title"
          className="fixed inset-0 z-50 flex items-center justify-center bg-black/75 backdrop-blur-sm p-4"
        >
          <div className="w-full max-w-md rounded-2xl border border-white/10 bg-zinc-900 p-6 shadow-2xl">
            <h2 id="apikey-modal-title" className="text-lg font-bold text-white mb-2">
              🔐 Acceso Beta — Gestión de X-API-Key
            </h2>
            <p className="text-xs text-gray-400 mb-4 leading-relaxed">
              Ingresa o actualiza tu clave de acceso para conectar con la API de FastMoney. Se guarda localmente en este navegador (<code>localStorage</code>). Si vienes de Telegram, usa <code>/web</code> para obtener tu enlace de acceso en 1 clic.
            </p>
            {error && (
              <p className="text-xs text-red-400 bg-red-500/10 border border-red-500/20 rounded-lg px-3 py-2 mb-4">
                {error}
              </p>
            )}
            <form onSubmit={handleSaveApiKey} className="flex flex-col gap-3">
              <input
                type="password"
                value={apiKeyInput}
                onChange={(e) => setApiKeyInput(e.target.value)}
                placeholder="Pega tu X-API-Key..."
                autoFocus
                className="w-full rounded-lg border border-white/15 bg-black/40 px-3 py-2.5 text-sm text-white placeholder-gray-500 focus:border-blue-500 focus:outline-none"
              />
              <div className="flex flex-wrap justify-between items-center gap-2 mt-2">
                {apiKey ? (
                  <button
                    type="button"
                    onClick={handleClearApiKey}
                    className="rounded-lg border border-red-500/30 bg-red-500/10 px-3.5 py-2 text-xs font-semibold text-red-300 hover:bg-red-500/20"
                  >
                    Cerrar sesión (Limpiar)
                  </button>
                ) : (
                  <span />
                )}
                <div className="flex gap-2">
                  {!authRequired && (
                    <button
                      type="button"
                      onClick={() => setShowKeyModal(false)}
                      className="rounded-lg border border-white/10 px-4 py-2 text-xs font-semibold text-gray-300 hover:bg-white/5"
                    >
                      Cancelar
                    </button>
                  )}
                  <button
                    type="submit"
                    className="rounded-lg bg-blue-600 px-4 py-2 text-xs font-bold text-white hover:bg-blue-500"
                  >
                    Guardar y Conectar
                  </button>
                </div>
              </div>
            </form>
          </div>
        </div>
      )}

      {/* Background Decorative Elements */}
      <div className="fixed top-[-10%] left-[-5%] w-[40%] h-[50%] bg-blue-600/5 blur-[120px] rounded-full -z-10 bg-blend-screen pointer-events-none" />
      <div className="fixed bottom-[-10%] right-[-5%] w-[40%] h-[50%] bg-purple-600/5 blur-[120px] rounded-full -z-10 bg-blend-overlay pointer-events-none" />
    </div>
  );
}

export default App;
