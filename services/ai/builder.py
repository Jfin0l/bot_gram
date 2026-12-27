import json
import logging
from pathlib import Path
from services.ai.context import get_user_context
from core.app_config import get_exchange_fee_config, resolve_effective_cost_pct
from core.user_db import get_user_exchange

logger = logging.getLogger(__name__)

_FUNDAMENTALS_PATH = Path(__file__).resolve().parent.parent.parent / "knowledge" / "fundamentals.md"


class AIContextBuilder:
    @staticmethod
    def build_payload(query: str, user_id: str, cost: float, intent: str = "general_query") -> dict:
        """
        Construye el Payload unificado que se le enviará al LLM ciego.
        Fase 2: Incluye historial de interacciones previas.
        Fase 3: Incluye RAG temporal si se detecta intent histórico.
        Sprint 6: Nunca asume 0.0% de costo en Binance; aplica comisiones maker/taker reales
        y refuerza velocidad de rotación y riesgo de inventario.
        """
        sys_instruction = (
            "Eres FastMoney Analyst, inteligencia financiera P2P. "
            "Descuenta siempre comisiones reales maker/taker (nunca asumas 0.0% en Binance) "
            "y prioriza velocidad de rotación y riesgo de inventario."
        )
        try:
            with open(_FUNDAMENTALS_PATH, "r", encoding="utf-8") as f:
                sys_instruction = f.read()
        except Exception as e:
            logger.warning(f"AI Builder: No se pudo cargar fundamentals.md ({e})")

        try:
            exchange = (get_user_exchange(user_id) or "binance").lower()
        except Exception:
            exchange = "binance"

        q_low = (query or "").lower()
        if "bybit" in q_low and "binance" not in q_low:
            exchange = "bybit"
        elif "binance" in q_low and "bybit" not in q_low:
            exchange = "binance"

        fees = get_exchange_fee_config(exchange)
        effective_cost, cost_source = resolve_effective_cost_pct(cost, exchange=exchange)

        ctx_manager = get_user_context(user_id)
        history_events = ctx_manager.get_context_summary()

        rag_text = ""
        if intent == "historical_rag":
            from services.ai.rag import HistoricalRAG
            rag_text = HistoricalRAG.fetch_historical_context(hours=48)

        ctx_text = ""
        if history_events:
            compact = json.dumps(history_events[-3:], separators=(",", ":"), ensure_ascii=False)
            ctx_text = f"DATOS JSON EN RAM:\n{compact}\n\n"
        elif not rag_text:
            ctx_text = (
                "⚠️ REGLA CRITICA: El historial de datos RAM está VACÍO. NO hay metadatos disponibles. "
                "Niégate A RESPONDER CUALQUIER ANÁLISIS NUMÉRICO, explica que requieres que se ejecuten "
                "los comandos nativos como /spread o /market primero para memorizar el contexto.\n\n"
            )

        chat_memory_text = ctx_manager.get_chat_history()

        cost_directives = (
            f"PREFERENCIAS Y ESTRUCTURA DE COSTOS ({exchange.upper()}):\n"
            f"- Exchange activo: {exchange.upper()}\n"
            f"- Comisiones configuradas: Maker {fees['maker_pct']:.2f}% | Taker {fees['taker_pct']:.2f}% (Round-trip: {fees['roundtrip_pct']:.2f}%)\n"
            f"- Costo Operativo Efectivo a descontar: {effective_cost:.2f}% ({cost_source})\n"
            f"- Regla estricta: Nunca asumas 0.0% de costo en Binance; calcula siempre Spread Neto = Spread Bruto - {effective_cost:.2f}%.\n"
            f"- Prioridad estratégica: evalúa primero velocidad de rotación (Real Flow/liquidez) y riesgo de inventario antes que el spread bruto aislado.\n"
        )

        system_block = f"{sys_instruction}\n\n{ctx_text}{rag_text}{chat_memory_text}{cost_directives}"

        return {
            "system": system_block,
            "query": query,
        }
