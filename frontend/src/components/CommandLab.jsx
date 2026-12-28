import { useState, useEffect, useCallback } from 'react';

const API_URL = import.meta.env.VITE_API_URL || '';

const COMMANDS = [
  { id: 'spread', label: '/spread', desc: 'Mapa de Calor Horario' },
  { id: 'depth', label: '/depth (Muros)', desc: 'Profundidad del Libro' },
  { id: 'flow', label: '/flow (Rotación)', desc: 'Flujo Real Compra/Venta' },
  { id: 'arbitraje', label: '/arbitraje (Binance vs Bybit)', desc: 'Comparativa Multi-Exchange' },
];

const CURRENCIES = ['COP', 'VES', 'ARS', 'CLP', 'PEN', 'MXN'];
const PAIRS = ['USDT-COP', 'USDT-VES', 'USDT-CLP', 'USDT-ARS', 'USDT-PEN', 'USDT-MXN', 'USDC-COP'];
const EXCHANGES = ['BINANCE', 'BYBIT'];
const NETWORK_FEE_PRESETS = [
  { id: 'bep20', label: 'BEP20 / Polygon (0.30 USDT)', value: 0.30 },
  { id: 'trc20', label: 'TRC20 (1.00 USDT)', value: 1.00 },
  { id: 'internal', label: 'Sin retiro / Interna (0.00 USDT)', value: 0.00 },
];

const DECISION_GUIDES = {
  spread: {
    title: '¿Cómo leer este gráfico y qué decisión tomar?',
    bullets: [
      'Cada celda representa el spread neto promedio (tras comisiones del exchange) para un día y hora exacta en UTC-5.',
      'Verde intenso (≥ 0.90% neto) marca las ventanas más rentables para publicar con margen cómodo; ámbar/rojo (< 0.50%) indica guerra de precios.',
      'Decisión práctica: agenda tus bloques de mayor capital en las franjas verdes destacadas y reduce ticket o espera durante las franjas rojas.',
    ],
  },
  depth: {
    title: '¿Cómo leer este gráfico y qué decisión tomar?',
    bullets: [
      'La curva verde (Compra) y la roja (Venta) muestran el volumen acumulado de USDT disponible a medida que te alejas de la mejor punta.',
      'Los marcadores verticales resaltan Muros de Liquidez: anuncios con capital anormalmente grande que actúan como techo o piso temporal del precio.',
      'Decisión práctica: nunca publiques justo detrás de un muro gigante (tu orden tardará mucho en rotar); ubícate ligeramente adelante del muro o ajusta tu spread.',
    ],
  },
  flow: {
    title: '¿Cómo leer este gráfico y qué decisión tomar?',
    bullets: [
      'Las barras verdes hacia arriba muestran volumen rotado por demanda compradora; las barras rojas hacia abajo muestran presión vendedora.',
      'El Delta Neto positivo indica que el mercado absorbe más USDT del que entra (sesgo alcista/demanda); negativo indica sobreoferta de vendedores.',
      'Decisión práctica: si el delta es fuertemente positivo, defiende tu margen en venta; si es negativo, prioriza rotación rápida para no quedar atrapado con inventario.',
    ],
  },
  arbitraje: {
    title: '¿Cómo leer este gráfico y qué decisión tomar?',
    bullets: [
      'Compara en tiempo real el precio promedio del Top 3 en Binance vs. Bybit descontando las comisiones maker/taker reales de cada plataforma.',
      'También evalúa rutas Cross-Exchange (comprar en un exchange y vender en el otro) mostrando la ganancia neta proyectada en tu moneda local.',
      'Decisión práctica: opera en el exchange o ruta marcada como "Mejor Opción Neta", siempre verificando tiempos de transferencia bancaria y cupos de liquidez.',
    ],
  },
};

function getHeatmapCellStyle(netSpread) {
  if (netSpread === null || netSpread === undefined) {
    return 'bg-white/[0.03] border-white/5 text-gray-600';
  }
  if (netSpread >= 1.2) return 'bg-emerald-500/80 border-emerald-400/50 text-white';
  if (netSpread >= 0.9) return 'bg-emerald-500/50 border-emerald-400/30 text-emerald-100';
  if (netSpread >= 0.5) return 'bg-amber-500/45 border-amber-400/30 text-amber-100';
  if (netSpread >= 0.0) return 'bg-orange-600/45 border-orange-500/30 text-orange-100';
  return 'bg-rose-600/60 border-rose-500/40 text-rose-100';
}

function SpreadHeatmapChart({ vizData }) {
  const [hovered, setHovered] = useState(null);
  const matrix = vizData?.matrix || [];
  const best = vizData?.best_window;
  const summary = vizData?.summary || {};

  if (!vizData?.has_data) {
    return (
      <div className="p-10 text-center text-sm text-gray-400 bg-black/30 rounded-xl border border-white/10">
        No hay suficientes muestras históricas de spread para {vizData?.exchange} {vizData?.pair} en el periodo {vizData?.period}.
      </div>
    );
  }

  return (
    <div className="flex flex-col gap-5">
      {/* KPIs resumen */}
      <div className="grid grid-cols-2 lg:grid-cols-4 gap-3">
        <div className="p-3.5 rounded-xl bg-black/40 border border-white/10">
          <span className="text-[10px] uppercase font-bold text-gray-400 block">Spread Neto Prom.</span>
          <span className={`text-xl font-black font-mono ${summary.avg_net_spread >= 0.5 ? 'text-emerald-400' : 'text-amber-400'}`}>
            {Number(summary.avg_net_spread || 0).toFixed(2)}%
          </span>
        </div>
        <div className="p-3.5 rounded-xl bg-black/40 border border-white/10">
          <span className="text-[10px] uppercase font-bold text-gray-400 block">Comisión Descontada</span>
          <span className="text-xl font-black font-mono text-rose-300">
            -{Number(summary.fee_pct || 0).toFixed(2)}%
          </span>
        </div>
        <div className="p-3.5 rounded-xl bg-black/40 border border-white/10">
          <span className="text-[10px] uppercase font-bold text-gray-400 block">Mejor Franja (UTC-5)</span>
          <span className="text-base font-black text-emerald-300">
            {best ? `${best.day_label} · ${String(best.hour).padStart(2, '0')}:00` : '—'}
          </span>
        </div>
        <div className="p-3.5 rounded-xl bg-black/40 border border-white/10">
          <span className="text-[10px] uppercase font-bold text-gray-400 block">Pico Neto Detectado</span>
          <span className="text-xl font-black font-mono text-white">
            {best ? `${Number(best.net_spread).toFixed(2)}%` : '—'}
          </span>
        </div>
      </div>

      {/* Tooltip activo */}
      <div className="min-h-[36px] px-4 py-2 rounded-lg bg-black/50 border border-white/10 flex flex-wrap items-center justify-between gap-2 text-xs">
        {hovered ? (
          <>
            <span className="font-bold text-white">
              📅 {hovered.day_label} · {String(hovered.hour).padStart(2, '0')}:00 UTC-5
            </span>
            <div className="flex flex-wrap gap-4 font-mono">
              <span className="text-gray-300">Bruto: <strong>{hovered.gross_spread !== null ? `${hovered.gross_spread.toFixed(2)}%` : 'Sin datos'}</strong></span>
              <span className={hovered.net_spread >= 0.9 ? 'text-emerald-400' : hovered.net_spread >= 0.5 ? 'text-amber-300' : 'text-rose-400'}>
                Neto: <strong>{hovered.net_spread !== null ? `${hovered.net_spread.toFixed(2)}%` : '—'}</strong>
              </span>
              <span className="text-gray-400">Muestras: {hovered.samples}</span>
            </div>
          </>
        ) : (
          <span className="text-gray-400">
            Pasa el cursor sobre cualquier celda del mapa (Días × 24h UTC-5) para inspeccionar el spread bruto y neto exacto.
          </span>
        )}
      </div>

      {/* Grid 7 días x 24 horas */}
      <div className="overflow-x-auto pb-2">
        <div className="min-w-[760px] flex flex-col gap-1.5">
          <div className="grid grid-cols-[96px_repeat(24,minmax(0,1fr))] gap-1 items-center">
            <span className="text-[10px] font-bold text-gray-500 uppercase">Día / Hora</span>
            {Array.from({ length: 24 }, (_, hr) => (
              <span key={hr} className="text-[9px] font-mono text-gray-500 text-center">
                {String(hr).padStart(2, '0')}
              </span>
            ))}
          </div>

          {matrix.map((row) => (
            <div key={row.date} className="grid grid-cols-[96px_repeat(24,minmax(0,1fr))] gap-1 items-center">
              <span className="text-[11px] font-semibold text-gray-300 truncate pr-2">{row.day_label}</span>
              {row.hours.map((cell) => {
                const isBest = best && best.date === row.date && best.hour === cell.hour;
                return (
                  <button
                    key={cell.hour}
                    type="button"
                    onMouseEnter={() => setHovered({ ...cell, day_label: row.day_label })}
                    onFocus={() => setHovered({ ...cell, day_label: row.day_label })}
                    onMouseLeave={() => setHovered(null)}
                    aria-label={`${row.day_label} ${String(cell.hour).padStart(2, '0')}:00 spread neto ${cell.net_spread ?? 'sin datos'}`}
                    className={`h-7 rounded border text-[9px] font-mono font-bold transition-transform hover:scale-110 hover:z-10 focus:outline-none focus:ring-2 focus:ring-white ${getHeatmapCellStyle(cell.net_spread)} ${
                      isBest ? 'ring-2 ring-emerald-300' : ''
                    }`}
                  >
                    {cell.net_spread !== null ? cell.net_spread.toFixed(1) : '·'}
                  </button>
                );
              })}
            </div>
          ))}
        </div>
      </div>

      {/* Leyenda de escala */}
      <div className="flex flex-wrap items-center gap-3 text-[11px] text-gray-400">
        <span className="font-bold uppercase text-[10px] text-gray-500">Escala Spread Neto:</span>
        <span className="flex items-center gap-1.5"><span className="w-3 h-3 rounded bg-rose-600/60 inline-block" /> &lt; 0%</span>
        <span className="flex items-center gap-1.5"><span className="w-3 h-3 rounded bg-orange-600/45 inline-block" /> 0–0.49%</span>
        <span className="flex items-center gap-1.5"><span className="w-3 h-3 rounded bg-amber-500/45 inline-block" /> 0.50–0.89%</span>
        <span className="flex items-center gap-1.5"><span className="w-3 h-3 rounded bg-emerald-500/50 inline-block" /> 0.90–1.19%</span>
        <span className="flex items-center gap-1.5"><span className="w-3 h-3 rounded bg-emerald-500/80 inline-block" /> ≥ 1.20%</span>
      </div>
    </div>
  );
}

function DepthStepChart({ vizData }) {
  const buyCurve = vizData?.buy_curve || [];
  const sellCurve = vizData?.sell_curve || [];
  const walls = vizData?.walls || [];
  const summary = vizData?.summary || {};

  if (!vizData?.has_data) {
    return (
      <div className="p-10 text-center text-sm text-gray-400 bg-black/30 rounded-xl border border-white/10">
        Sin datos de profundidad en RAM para {vizData?.exchange} {vizData?.pair}. Verifica que el worker esté activo.
      </div>
    );
  }

  const width = 760;
  const height = 270;
  const pad = { top: 20, right: 20, bottom: 34, left: 60 };
  const innerW = width - pad.left - pad.right;
  const innerH = height - pad.top - pad.bottom;

  // Ordenar por precio ascendente: lado Venta (sells) a la izquierda, lado Compra (buys) a la derecha
  const sellSorted = [...sellCurve].sort((a, b) => a.price - b.price);
  const buySorted = [...buyCurve].sort((a, b) => a.price - b.price);
  const allPoints = [...sellSorted, ...buySorted];
  const minP = Math.min(...allPoints.map((p) => p.price));
  const maxP = Math.max(...allPoints.map((p) => p.price));
  const priceSpan = maxP - minP || 1;
  const maxVol = Math.max(
    ...buyCurve.map((p) => p.cum_volume),
    ...sellCurve.map((p) => p.cum_volume),
    1
  );

  const xOf = (price) => pad.left + ((price - minP) / priceSpan) * innerW;
  const yOf = (vol) => pad.top + innerH - (vol / maxVol) * innerH;

  const buildStepPath = (pts) => {
    if (!pts.length) return '';
    let d = `M ${xOf(pts[0].price).toFixed(1)} ${yOf(pts[0].cum_volume).toFixed(1)}`;
    for (let i = 1; i < pts.length; i += 1) {
      const prevY = yOf(pts[i - 1].cum_volume).toFixed(1);
      const curX = xOf(pts[i].price).toFixed(1);
      const curY = yOf(pts[i].cum_volume).toFixed(1);
      d += ` L ${curX} ${prevY} L ${curX} ${curY}`;
    }
    return d;
  };

  const buildAreaPath = (pts) => {
    if (!pts.length) return '';
    const line = buildStepPath(pts);
    const lastX = xOf(pts[pts.length - 1].price).toFixed(1);
    const firstX = xOf(pts[0].price).toFixed(1);
    const baseY = (pad.top + innerH).toFixed(1);
    return `${line} L ${lastX} ${baseY} L ${firstX} ${baseY} Z`;
  };

  const sellLine = buildStepPath(sellSorted);
  const sellArea = buildAreaPath(sellSorted);
  const buyLine = buildStepPath(buySorted);
  const buyArea = buildAreaPath(buySorted);

  return (
    <div className="flex flex-col gap-5">
      <div className="grid grid-cols-2 lg:grid-cols-4 gap-3">
        <div className="p-3.5 rounded-xl bg-black/40 border border-white/10">
          <span className="text-[10px] uppercase font-bold text-gray-400 block">Mejor Venta / Compra</span>
          <span className="text-sm font-black font-mono text-white">
            {summary.best_sell?.toLocaleString() ?? '—'} / {summary.best_buy?.toLocaleString() ?? '—'}
          </span>
        </div>
        <div className="p-3.5 rounded-xl bg-black/40 border border-white/10">
          <span className="text-[10px] uppercase font-bold text-gray-400 block">Volumen Compra (USDT)</span>
          <span className="text-lg font-black font-mono text-emerald-400">
            {Number(summary.total_buy_volume || 0).toLocaleString()}
          </span>
        </div>
        <div className="p-3.5 rounded-xl bg-black/40 border border-white/10">
          <span className="text-[10px] uppercase font-bold text-gray-400 block">Volumen Venta (USDT)</span>
          <span className="text-lg font-black font-mono text-rose-400">
            {Number(summary.total_sell_volume || 0).toLocaleString()}
          </span>
        </div>
        <div className="p-3.5 rounded-xl bg-black/40 border border-white/10">
          <span className="text-[10px] uppercase font-bold text-gray-400 block">Muros Detectados</span>
          <span className="text-lg font-black font-mono text-amber-300">{walls.length}</span>
        </div>
      </div>

      {/* SVG Order Book Depth Chart */}
      <div className="w-full rounded-xl bg-black/40 border border-white/10 p-3 overflow-x-auto">
        <svg viewBox={`0 0 ${width} ${height}`} className="w-full min-w-[540px] h-auto" role="img" aria-label="Gráfico de profundidad escalonado del libro P2P">
          {/* Grid horizontal */}
          {[0, 0.25, 0.5, 0.75, 1].map((ratio) => {
            const y = pad.top + innerH * (1 - ratio);
            const val = maxVol * ratio;
            return (
              <g key={ratio}>
                <line x1={pad.left} y1={y} x2={width - pad.right} y2={y} stroke="rgba(255,255,255,0.08)" strokeDasharray="3 3" />
                <text x={pad.left - 8} y={y + 3} textAnchor="end" fill="#9ca3af" fontSize="10" fontFamily="monospace">
                  {val >= 1000 ? `${(val / 1000).toFixed(0)}k` : val.toFixed(0)}
                </text>
              </g>
            );
          })}

          {/* Áreas y curvas escalonadas */}
          {sellArea && <path d={sellArea} fill="rgba(244, 63, 94, 0.20)" />}
          {sellLine && <path d={sellLine} fill="none" stroke="#f43f5e" strokeWidth="2.5" />}

          {buyArea && <path d={buyArea} fill="rgba(16, 185, 129, 0.20)" />}
          {buyLine && <path d={buyLine} fill="none" stroke="#10b981" strokeWidth="2.5" />}

          {/* Marcadores de Muros de Liquidez */}
          {walls.map((w, idx) => {
            const wx = xOf(w.price);
            return (
              <g key={`${w.side}-${w.price}-${idx}`}>
                <line
                  x1={wx}
                  y1={pad.top}
                  x2={wx}
                  y2={pad.top + innerH}
                  stroke="#f59e0b"
                  strokeWidth="1.5"
                  strokeDasharray="4 3"
                />
                <circle cx={wx} cy={pad.top + 8} r="4" fill="#f59e0b" />
              </g>
            );
          })}

          {/* Etiquetas de eje X (precio) */}
          <text x={pad.left} y={height - 8} fill="#9ca3af" fontSize="10" fontFamily="monospace">
            {minP.toLocaleString(undefined, { maximumFractionDigits: 2 })}
          </text>
          {summary.mid_price && (
            <text x={xOf(summary.mid_price)} y={height - 8} textAnchor="middle" fill="#e5e7eb" fontSize="10" fontFamily="monospace">
              Mid: {summary.mid_price.toLocaleString(undefined, { maximumFractionDigits: 2 })}
            </text>
          )}
          <text x={width - pad.right} y={height - 8} textAnchor="end" fill="#9ca3af" fontSize="10" fontFamily="monospace">
            {maxP.toLocaleString(undefined, { maximumFractionDigits: 2 })}
          </text>
        </svg>
      </div>

      {/* Lista de muros detectados */}
      {walls.length > 0 && (
        <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-2.5">
          {walls.slice(0, 4).map((w, idx) => (
            <div key={idx} className="p-3 rounded-xl bg-amber-500/10 border border-amber-500/25 text-xs flex flex-col gap-1">
              <div className="flex justify-between items-center">
                <span className={`font-black uppercase text-[10px] ${w.side === 'buy' ? 'text-emerald-300' : 'text-rose-300'}`}>
                  🧱 Muro {w.side === 'buy' ? 'Compra' : 'Venta'} {w.pos ? `#${w.pos}` : ''}
                </span>
                <span className="font-mono text-amber-200 font-bold">{Number(w.volume).toLocaleString()} USDT</span>
              </div>
              <span className="font-mono text-white font-semibold">Precio: {Number(w.price).toLocaleString()}</span>
              <span className="text-[10px] text-gray-400 truncate">{w.merchant}</span>
            </div>
          ))}
        </div>
      )}
    </div>
  );
}

function FlowDivergingChart({ vizData }) {
  const series = vizData?.series || [];
  const summary = vizData?.summary || {};

  if (!vizData?.has_data) {
    return (
      <div className="p-10 text-center text-sm text-gray-400 bg-black/30 rounded-xl border border-white/10">
        Aún no hay eventos de rotación de volumen registrados en la ventana {vizData?.window} para {vizData?.exchange} {vizData?.pair}.
      </div>
    );
  }

  const maxAbs = Math.max(
    ...series.map((b) => Math.max(b.buy_volume || 0, b.sell_volume || 0)),
    1
  );

  return (
    <div className="flex flex-col gap-5">
      <div className="grid grid-cols-2 lg:grid-cols-4 gap-3">
        <div className="p-3.5 rounded-xl bg-black/40 border border-white/10">
          <span className="text-[10px] uppercase font-bold text-gray-400 block">Flujo Entrante (Compra)</span>
          <span className="text-lg font-black font-mono text-emerald-400">
            +{Number(summary.total_buy || 0).toLocaleString()} USDT
          </span>
        </div>
        <div className="p-3.5 rounded-xl bg-black/40 border border-white/10">
          <span className="text-[10px] uppercase font-bold text-gray-400 block">Flujo Saliente (Venta)</span>
          <span className="text-lg font-black font-mono text-rose-400">
            -{Number(summary.total_sell || 0).toLocaleString()} USDT
          </span>
        </div>
        <div className="p-3.5 rounded-xl bg-black/40 border border-white/10">
          <span className="text-[10px] uppercase font-bold text-gray-400 block">Delta Neto</span>
          <span className={`text-lg font-black font-mono ${summary.net_delta >= 0 ? 'text-emerald-300' : 'text-rose-300'}`}>
            {summary.net_delta >= 0 ? '+' : ''}{Number(summary.net_delta || 0).toLocaleString()} USDT
          </span>
        </div>
        <div className="p-3.5 rounded-xl bg-black/40 border border-white/10">
          <span className="text-[10px] uppercase font-bold text-gray-400 block">Dominancia ({vizData.window})</span>
          <span className="text-base font-black text-white">
            {summary.dominant_side === 'BUY' ? '🟢 Demanda (Compra)' : summary.dominant_side === 'SELL' ? '🔴 Oferta (Venta)' : '⚪ Equilibrado'}
          </span>
        </div>
      </div>

      {/* Barras divergentes puras con Tailwind */}
      <div className="rounded-xl bg-black/40 border border-white/10 p-5 overflow-x-auto">
        <div className="min-w-[520px] grid gap-2" style={{ gridTemplateColumns: `repeat(${series.length}, minmax(0, 1fr))` }}>
          {series.map((b, idx) => {
            const buyPct = Math.round(((b.buy_volume || 0) / maxAbs) * 100);
            const sellPct = Math.round(((b.sell_volume || 0) / maxAbs) * 100);
            return (
              <div key={`${b.bucket}-${idx}`} className="flex flex-col items-center gap-1 group">
                {/* Mitad superior: Compra (Verde) */}
                <div className="h-28 w-full flex items-end justify-center">
                  <div
                    title={`Compra ${b.bucket}: +${b.buy_volume.toLocaleString()} USDT`}
                    style={{ height: `${Math.max(buyPct, b.buy_volume > 0 ? 6 : 0)}%` }}
                    className="w-5 sm:w-7 rounded-t bg-emerald-500/80 group-hover:bg-emerald-400 transition-all"
                  />
                </div>

                {/* Línea cero */}
                <div className="w-full h-px bg-white/20" />

                {/* Mitad inferior: Venta (Rojo) */}
                <div className="h-28 w-full flex items-start justify-center">
                  <div
                    title={`Venta ${b.bucket}: -${b.sell_volume.toLocaleString()} USDT`}
                    style={{ height: `${Math.max(sellPct, b.sell_volume > 0 ? 6 : 0)}%` }}
                    className="w-5 sm:w-7 rounded-b bg-rose-500/80 group-hover:bg-rose-400 transition-all"
                  />
                </div>

                <span className="text-[10px] font-mono text-gray-400 mt-1">{b.bucket}</span>
              </div>
            );
          })}
        </div>
      </div>
    </div>
  );
}

function ArbitrajeComparisonView({ vizData }) {
  const exchanges = vizData?.exchanges || {};
  const crossRoutes = vizData?.cross_routes || [];
  const best = vizData?.best_option;
  const fiat = vizData?.fiat || 'COP';

  if (!vizData?.has_data) {
    return (
      <div className="p-10 text-center text-sm text-gray-400 bg-black/30 rounded-xl border border-white/10">
        No hay datos en vivo suficientes en Binance ni Bybit para USDT-{fiat}.
      </div>
    );
  }

  return (
    <div className="flex flex-col gap-5">
      {best && (
        <div className="p-4 rounded-xl border border-emerald-500/35 bg-emerald-500/10 flex flex-wrap items-center justify-between gap-3">
          <div>
            <span className="text-[10px] font-black uppercase tracking-wider text-emerald-300 block">
              🏆 Mejor Opción Neta Detectada
            </span>
            <span className="text-base font-extrabold text-white">{best.label}</span>
          </div>
          <div className="text-right font-mono">
            <span className={`text-xl font-black block ${best.net_pct >= 0 ? 'text-emerald-300' : 'text-rose-300'}`}>
              {best.net_pct >= 0 ? '+' : ''}{Number(best.net_pct).toFixed(2)}% neto
            </span>
            <span className="text-xs text-gray-200">
              {best.profit_fiat >= 0 ? '+' : ''}{Number(best.profit_fiat).toLocaleString(undefined, { maximumFractionDigits: 0 })} {fiat} / ciclo
            </span>
          </div>
        </div>
      )}

      {/* Comparativa lado a lado Binance vs Bybit */}
      <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
        {['BINANCE', 'BYBIT'].map((ex) => {
          const info = exchanges[ex] || {};
          const isProfitable = (info.net_spread_pct ?? -1) > 0;
          return (
            <div key={ex} className="p-5 rounded-xl bg-black/40 border border-white/10 flex flex-col gap-3">
              <div className="flex items-center justify-between border-b border-white/10 pb-2.5">
                <span className="text-sm font-black tracking-wider text-white">{ex} · USDT-{fiat}</span>
                <span className="text-[10px] font-mono px-2 py-0.5 rounded bg-white/10 text-gray-300">
                  Comisión: {Number(info.fee_pct || 0).toFixed(2)}%
                </span>
              </div>

              {info.has_data ? (
                <>
                  <div className="grid grid-cols-2 gap-3 text-xs font-mono">
                    <div className="p-2.5 rounded-lg bg-white/5">
                      <span className="text-[10px] text-gray-400 block">Compra (Top 3)</span>
                      <span className="text-sm font-bold text-white">{Number(info.buy_price).toLocaleString(undefined, { maximumFractionDigits: 2 })}</span>
                    </div>
                    <div className="p-2.5 rounded-lg bg-white/5">
                      <span className="text-[10px] text-gray-400 block">Venta (Top 3)</span>
                      <span className="text-sm font-bold text-white">{Number(info.sell_price).toLocaleString(undefined, { maximumFractionDigits: 2 })}</span>
                    </div>
                  </div>
                  <div className="flex items-center justify-between pt-1">
                    <div>
                      <span className="text-[10px] uppercase text-gray-400 block">Spread Neto</span>
                      <span className={`text-lg font-black font-mono ${isProfitable ? 'text-emerald-400' : 'text-rose-400'}`}>
                        {Number(info.net_spread_pct).toFixed(2)}%
                      </span>
                      <span className="text-[10px] text-gray-500 ml-2 font-mono">
                        (Bruto {Number(info.gross_spread_pct).toFixed(2)}%)
                      </span>
                    </div>
                    <div className="text-right">
                      <span className="text-[10px] uppercase text-gray-400 block">Ganancia / Ciclo</span>
                      <span className={`text-lg font-black font-mono ${isProfitable ? 'text-emerald-300' : 'text-rose-300'}`}>
                        {info.profit_fiat >= 0 ? '+' : ''}{Number(info.profit_fiat).toLocaleString(undefined, { maximumFractionDigits: 0 })} {fiat}
                      </span>
                    </div>
                  </div>
                </>
              ) : (
                <p className="text-xs text-gray-500 py-4">Sin datos activos en {ex} para {fiat}.</p>
              )}
            </div>
          );
        })}
      </div>

      {/* Rutas Cross-Exchange con Fee On-Chain y Break-Even */}
      {crossRoutes.length > 0 && (
        <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
          {crossRoutes.map((route) => (
            <div key={route.route} className="p-4 rounded-xl bg-white/[0.03] border border-white/10 flex flex-col gap-2">
              <div className="flex items-center justify-between gap-3">
                <div>
                  <span className="text-[10px] font-bold uppercase text-premium-accent block">Ruta Cross-Exchange</span>
                  <span className="text-sm font-black text-white">{route.route}</span>
                  <span className="text-[10px] font-mono text-gray-400 block">
                    Bruto {Number(route.gross_pct).toFixed(2)}% · Exchange -{Number(route.fee_pct).toFixed(2)}% · Red -{Number(route.network_fee_usdt || 0).toFixed(2)} {vizData.asset || 'USDT'} ({Number(route.network_fee_fiat || 0).toLocaleString(undefined, { maximumFractionDigits: 0 })} {fiat})
                  </span>
                </div>
                <div className="text-right font-mono">
                  <span className={`text-base font-black block ${route.profit_fiat > 0 ? 'text-emerald-400' : 'text-rose-400'}`}>
                    {route.net_pct >= 0 ? '+' : ''}{Number(route.net_pct).toFixed(2)}%
                  </span>
                  <span className="text-xs text-gray-300">
                    {route.profit_fiat >= 0 ? '+' : ''}{Number(route.profit_fiat).toLocaleString(undefined, { maximumFractionDigits: 0 })} {fiat}
                  </span>
                </div>
              </div>
              <div className="pt-1.5 border-t border-white/5 flex items-center justify-between text-[11px] font-mono">
                <span className="text-gray-400">Capital mínimo (Break-Even):</span>
                <span className={route.is_above_break_even ? 'text-emerald-300 font-bold' : 'text-amber-300 font-bold'}>
                  {route.break_even_capital_fiat !== null && route.break_even_capital_fiat !== undefined
                    ? `${Number(route.break_even_capital_fiat).toLocaleString(undefined, { maximumFractionDigits: 0 })} ${fiat}`
                    : 'No rentable con spread actual'}
                </span>
              </div>
            </div>
          ))}
        </div>
      )}

      {/* Aviso de Capital Mínimo Rentable (Break-Even) */}
      {crossRoutes.length > 0 && (() => {
        const minBE = vizData.min_break_even_capital_fiat;
        const cap = Number(vizData.capital || 0);
        const netFee = Number(vizData.network_fee_usdt || 0);
        const hasProfitableCross = crossRoutes.some((r) => r.profit_fiat > 0);

        if (minBE === null || minBE === undefined) {
          return (
            <div className="p-3.5 rounded-xl border border-rose-500/30 bg-rose-500/10 text-xs text-rose-200">
              ⚠️ <strong>Arbitraje cruzado no rentable ahora:</strong> el spread actual entre Binance y Bybit no cubre ni siquiera las comisiones P2P, independientemente del capital.
            </div>
          );
        }

        if (!hasProfitableCross || cap <= minBE) {
          return (
            <div className="p-3.5 rounded-xl border border-amber-500/35 bg-amber-500/10 text-xs text-amber-200">
              ⚠️ <strong>Alerta de Capital Mínimo (Break-Even):</strong> con un costo de red de <strong>{netFee.toFixed(2)} {vizData.asset || 'USDT'}</strong>, necesitas al menos <strong>{Number(minBE).toLocaleString(undefined, { maximumFractionDigits: 0 })} {fiat}</strong> para cubrir el retiro on-chain sin perder dinero. Con tu capital actual ({cap.toLocaleString(undefined, { maximumFractionDigits: 0 })} {fiat}) conviene operar en un solo exchange o usar transferencia interna (0.00 USDT).
            </div>
          );
        }

        return (
          <div className="p-3.5 rounded-xl border border-emerald-500/30 bg-emerald-500/10 text-xs text-emerald-200">
            ✅ <strong>Capital sobre Break-Even:</strong> tu capital ({cap.toLocaleString(undefined, { maximumFractionDigits: 0 })} {fiat}) supera el mínimo de equilibrio (<strong>{Number(minBE).toLocaleString(undefined, { maximumFractionDigits: 0 })} {fiat}</strong>) tras descontar {netFee.toFixed(2)} {vizData.asset || 'USDT'} de red on-chain.
          </div>
        );
      })()}
    </div>
  );
}

export default function CommandLab({ apiKey, defaultCurrency = 'COP', defaultExchange = 'BINANCE', defaultCapital = 1000000 }) {
  const [command, setCommand] = useState('spread');
  const [pair, setPair] = useState(`USDT-${defaultCurrency}`);
  const [currency, setCurrency] = useState(defaultCurrency);
  const [exchange, setExchange] = useState(defaultExchange.toUpperCase());
  const [period, setPeriod] = useState('7d');
  const [flowWindow, setFlowWindow] = useState('1h');
  const [capital, setCapital] = useState(defaultCapital);
  const [networkFeeUsdt, setNetworkFeeUsdt] = useState(0.30);

  const [vizData, setVizData] = useState(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState(null);

  const executeCommand = useCallback(async () => {
    if (!apiKey) {
      setError('Configura tu X-API-Key (o entra desde /web en Telegram) para ejecutar comandos.');
      return;
    }

    setLoading(true);
    setError(null);
    try {
      const params = new URLSearchParams({
        command,
        pair: command === 'arbitraje' ? `USDT-${currency}` : pair,
        exchange,
      });
      if (command === 'spread') params.set('period', period);
      if (command === 'flow') params.set('window', flowWindow);
      if (command === 'arbitraje') {
        params.set('fiat', currency);
        params.set('capital', String(Math.max(1, Number(capital) || 1000000)));
        params.set('network_fee_usdt', String(Math.max(0, Number(networkFeeUsdt) || 0)));
      }

      const resp = await fetch(`${API_URL}/api/v3/viz?${params.toString()}`, {
        headers: { 'X-API-Key': apiKey },
      });
      if (resp.status === 401 || resp.status === 403) {
        throw new Error('Clave X-API-Key inválida o expirada.');
      }
      if (!resp.ok) {
        throw new Error(`Error del servidor (${resp.status}) al consultar /api/v3/viz.`);
      }
      const json = await resp.json();
      setVizData(json);
    } catch (err) {
      setError(err.message || 'No se pudo ejecutar el comando.');
    } finally {
      setLoading(false);
    }
  }, [apiKey, command, pair, currency, exchange, period, flowWindow, capital, networkFeeUsdt]);

  useEffect(() => {
    executeCommand();
  }, [executeCommand]);

  const guide = DECISION_GUIDES[command] || DECISION_GUIDES.spread;
  const cmdPreview =
    command === 'arbitraje'
      ? `/arbitraje ${currency} ${Number(capital || 0).toLocaleString()} --fee ${Number(networkFeeUsdt || 0).toFixed(2)}USDT`
      : command === 'spread'
      ? `/spread ${exchange.toLowerCase()} ${pair.toLowerCase()} ${period}`
      : command === 'flow'
      ? `/flow ${exchange.toLowerCase()} ${pair.toLowerCase()} ${flowWindow}`
      : `/depth ${exchange.toLowerCase()} ${pair.toLowerCase()}`;

  return (
    <div className="flex flex-col gap-6 w-full">
      {/* Barra superior estilo Terminal Interactiva */}
      <section aria-label="Consola visual interactiva de comandos" className="glass-card p-5 border-white/10 bg-[#131314]/80 flex flex-col gap-4">
        <div className="flex flex-wrap items-center justify-between gap-2 border-b border-white/10 pb-3">
          <div className="flex items-center gap-2 font-mono text-xs">
            <span className="text-emerald-400 font-black">fastmoney@p2p:~$</span>
            <span className="text-white font-bold">{cmdPreview}</span>
          </div>
          {vizData?.cache && (
            <span className="text-[10px] font-mono px-2.5 py-1 rounded-full bg-white/5 border border-white/10 text-gray-300">
              {vizData.cache.hit ? '⚡ Caché RAM' : '🔄 Consulta fresca'} · TTL {vizData.cache.ttl_seconds}s
            </span>
          )}
        </div>

        {/* Selector de Comando */}
        <div className="flex flex-wrap gap-2" role="group" aria-label="Selector de comando visual">
          {COMMANDS.map((c) => {
            const active = command === c.id;
            return (
              <button
                key={c.id}
                type="button"
                onClick={() => setCommand(c.id)}
                className={`px-3.5 py-2 rounded-xl text-xs font-bold border transition-all ${
                  active
                    ? 'bg-premium-accent text-white border-premium-accent shadow-lg'
                    : 'bg-white/5 text-gray-300 border-white/10 hover:bg-white/10 hover:text-white'
                }`}
              >
                {c.label}
              </button>
            );
          })}
        </div>

        {/* Selectores dinámicos + Botón Ejecutar */}
        <div className="flex flex-wrap items-end gap-3 pt-1">
          <div className="flex flex-col gap-1">
            <label htmlFor="viz-currency" className="text-[10px] font-bold uppercase text-gray-400">
              {command === 'arbitraje' ? 'Moneda Fiat' : 'Par'}
            </label>
            {command === 'arbitraje' ? (
              <select
                id="viz-currency"
                value={currency}
                onChange={(e) => setCurrency(e.target.value)}
                className="bg-black/60 border border-white/15 rounded-lg text-xs px-3 py-2 text-white font-bold outline-none focus:border-premium-accent"
              >
                {CURRENCIES.map((c) => (
                  <option key={c} value={c} className="bg-[#131314]">
                    {c}
                  </option>
                ))}
              </select>
            ) : (
              <select
                id="viz-currency"
                value={pair}
                onChange={(e) => setPair(e.target.value)}
                className="bg-black/60 border border-white/15 rounded-lg text-xs px-3 py-2 text-white font-bold outline-none focus:border-premium-accent"
              >
                {PAIRS.map((p) => (
                  <option key={p} value={p} className="bg-[#131314]">
                    {p}
                  </option>
                ))}
              </select>
            )}
          </div>

          {command !== 'arbitraje' && (
            <div className="flex flex-col gap-1">
              <label htmlFor="viz-exchange" className="text-[10px] font-bold uppercase text-gray-400">Exchange</label>
              <select
                id="viz-exchange"
                value={exchange}
                onChange={(e) => setExchange(e.target.value)}
                className="bg-black/60 border border-white/15 rounded-lg text-xs px-3 py-2 text-white font-bold outline-none focus:border-premium-accent"
              >
                {EXCHANGES.map((ex) => (
                  <option key={ex} value={ex} className="bg-[#131314]">{ex}</option>
                ))}
              </select>
            </div>
          )}

          {command === 'spread' && (
            <div className="flex flex-col gap-1">
              <label htmlFor="viz-period" className="text-[10px] font-bold uppercase text-gray-400">Periodo</label>
              <select
                id="viz-period"
                value={period}
                onChange={(e) => setPeriod(e.target.value)}
                className="bg-black/60 border border-white/15 rounded-lg text-xs px-3 py-2 text-white font-bold outline-none focus:border-premium-accent"
              >
                <option value="24h" className="bg-[#131314]">Últimas 24h</option>
                <option value="7d" className="bg-[#131314]">Últimos 7 días</option>
              </select>
            </div>
          )}

          {command === 'flow' && (
            <div className="flex flex-col gap-1">
              <label htmlFor="viz-window" className="text-[10px] font-bold uppercase text-gray-400">Ventana</label>
              <select
                id="viz-window"
                value={flowWindow}
                onChange={(e) => setFlowWindow(e.target.value)}
                className="bg-black/60 border border-white/15 rounded-lg text-xs px-3 py-2 text-white font-bold outline-none focus:border-premium-accent"
              >
                <option value="1h" className="bg-[#131314]">Última 1h</option>
                <option value="3h" className="bg-[#131314]">Últimas 3h</option>
              </select>
            </div>
          )}

          {command === 'arbitraje' && (
            <>
              <div className="flex flex-col gap-1">
                <label htmlFor="viz-capital" className="text-[10px] font-bold uppercase text-gray-400">
                  Capital ({currency})
                </label>
                <input
                  id="viz-capital"
                  type="number"
                  min="1"
                  value={capital}
                  onChange={(e) => setCapital(Number(e.target.value))}
                  className="bg-black/60 border border-white/15 rounded-lg text-xs px-3 py-2 text-white font-mono w-36 outline-none focus:border-premium-accent"
                />
              </div>

              <div className="flex flex-col gap-1">
                <label htmlFor="viz-network-preset" className="text-[10px] font-bold uppercase text-gray-400">
                  Red On-Chain (Retiro)
                </label>
                <select
                  id="viz-network-preset"
                  value={
                    NETWORK_FEE_PRESETS.some((p) => Math.abs(p.value - Number(networkFeeUsdt)) < 0.001)
                      ? String(Number(networkFeeUsdt).toFixed(2))
                      : 'custom'
                  }
                  onChange={(e) => {
                    if (e.target.value !== 'custom') setNetworkFeeUsdt(Number(e.target.value));
                  }}
                  className="bg-black/60 border border-white/15 rounded-lg text-xs px-3 py-2 text-white font-bold outline-none focus:border-premium-accent"
                >
                  {NETWORK_FEE_PRESETS.map((preset) => (
                    <option key={preset.id} value={preset.value.toFixed(2)} className="bg-[#131314]">
                      {preset.label}
                    </option>
                  ))}
                  <option value="custom" className="bg-[#131314]">Personalizado</option>
                </select>
              </div>

              <div className="flex flex-col gap-1">
                <label htmlFor="viz-network-fee" className="text-[10px] font-bold uppercase text-gray-400">
                  Fee Red (USDT)
                </label>
                <input
                  id="viz-network-fee"
                  type="number"
                  step="0.05"
                  min="0"
                  value={networkFeeUsdt}
                  onChange={(e) => setNetworkFeeUsdt(Number(e.target.value))}
                  className="bg-black/60 border border-white/15 rounded-lg text-xs px-3 py-2 text-white font-mono w-24 outline-none focus:border-premium-accent"
                />
              </div>
            </>
          )}

          <button
            type="button"
            onClick={executeCommand}
            disabled={loading}
            className="ml-auto px-5 py-2 rounded-xl bg-emerald-600 hover:bg-emerald-500 disabled:opacity-60 text-white text-xs font-black uppercase tracking-wider transition-all"
          >
            {loading ? 'Ejecutando...' : '▶ Ejecutar'}
          </button>
        </div>
      </section>

      {/* Lienzo de visualización estadística */}
      <section className="glass-card p-5 sm:p-6 border-white/10 bg-white/[0.03]">
        {error ? (
          <div className="p-6 rounded-xl bg-rose-500/10 border border-rose-500/30 text-sm text-rose-200">
            ⚠️ {error}
          </div>
        ) : loading && !vizData ? (
          <div className="p-12 flex flex-col items-center justify-center gap-3">
            <div className="w-8 h-8 border-4 border-premium-accent border-t-transparent rounded-full animate-spin" />
            <span className="text-xs text-gray-400 font-mono">Consultando /api/v3/viz...</span>
          </div>
        ) : (
          <>
            {command === 'spread' && vizData?.command === 'spread' && <SpreadHeatmapChart vizData={vizData} />}
            {command === 'depth' && vizData?.command === 'depth' && <DepthStepChart vizData={vizData} />}
            {command === 'flow' && vizData?.command === 'flow' && <FlowDivergingChart vizData={vizData} />}
            {command === 'arbitraje' && vizData?.command === 'arbitraje' && <ArbitrajeComparisonView vizData={vizData} />}
          </>
        )}
      </section>

      {/* Tarjeta fija de lectura y toma de decisiones */}
      <section aria-label="Guía de interpretación del gráfico" className="glass-card p-5 border-l-4 border-l-premium-accent bg-premium-accent/5">
        <h3 className="text-xs font-black uppercase tracking-wider text-white mb-2.5">
          💡 {guide.title}
        </h3>
        <ul className="space-y-1.5 text-xs text-gray-300 leading-relaxed list-disc pl-5">
          {guide.bullets.map((line, i) => (
            <li key={i}>{line}</li>
          ))}
        </ul>
      </section>
    </div>
  );
}
