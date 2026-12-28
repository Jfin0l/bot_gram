"""Centralized app and detectors configuration.

Defaults are provided and can be overridden with environment variables.
Keep this file small and dependency-free so other modules can import it safely.
"""
from dataclasses import dataclass
import os
import json
from typing import Any, Dict


def _env_bool(key: str, default: bool) -> bool:
    v = os.getenv(key)
    if v is None:
        return default
    return v.lower() in ("1", "true", "yes", "y")


def _env_int(key: str, default: int) -> int:
    try:
        return int(os.getenv(key, str(default)))
    except Exception:
        return default


def _env_float(key: str, default: float) -> float:
    try:
        return float(os.getenv(key, str(default)))
    except Exception:
        return default


# Basic app-level defaults
RAM_WINDOW_HOURS = _env_int("RAM_WINDOW_HOURS", 3)
WINDOW_SECONDS = _env_int("WINDOW_SECONDS", RAM_WINDOW_HOURS * 3600)
INGEST_MIN_ROWS = _env_int("INGEST_MIN_ROWS", 100)
DEFAULT_TZ = os.getenv("DEFAULT_TZ", "America/Bogota")

# Configuración del sistema de automatización /auto
AUTOMATION_MIN_MINUTES = _env_int("AUTO_MIN_INTERVAL", 30)
AUTOMATION_CONDITIONAL_MIN_MINUTES = _env_int("AUTO_CONDITIONAL_MIN_INTERVAL", 5)
AUTOMATION_MAX_TASKS = {
    "FREE": _env_int("AUTO_MAX_FREE", 1),
    "PRO": _env_int("AUTO_MAX_PRO", 3),
    "WHALE": _env_int("AUTO_MAX_WHALE", 10),
    "ADMIN": 999
}


def get_exchange_fee_config(exchange: str = "binance") -> Dict[str, float]:
    """Retorna las comisiones maker/taker y round-trip (%) configuradas por exchange."""
    ex = (exchange or "binance").strip().lower()
    if ex == "binance":
        maker = _env_float("BINANCE_MAKER_FEE_PCT", 0.16)
        taker = _env_float("BINANCE_TAKER_FEE_PCT", 0.16)
        default_rt = round(maker + taker, 4)
        roundtrip = _env_float("BINANCE_DEFAULT_FEE_PCT", default_rt)
        return {"maker_pct": maker, "taker_pct": taker, "roundtrip_pct": roundtrip}
    if ex == "bybit":
        maker = _env_float("BYBIT_MAKER_FEE_PCT", 0.0)
        taker = _env_float("BYBIT_TAKER_FEE_PCT", 0.0)
        default_rt = round(maker + taker, 4)
        roundtrip = _env_float("BYBIT_DEFAULT_FEE_PCT", default_rt)
        return {"maker_pct": maker, "taker_pct": taker, "roundtrip_pct": roundtrip}
    return {"maker_pct": 0.16, "taker_pct": 0.16, "roundtrip_pct": 0.32}


def resolve_effective_cost_pct(user_cost_pct: float, exchange: str = "binance") -> tuple[float, str]:
    """Resuelve el costo operativo efectivo (%).

    Nunca asume 0.0% por defecto en Binance: si el usuario no configuró un costo
    personalizado (> 0), aplica las comisiones reales maker/taker configuradas.
    """
    try:
        user_val = float(user_cost_pct or 0.0)
    except (TypeError, ValueError):
        user_val = 0.0

    fees = get_exchange_fee_config(exchange)
    if user_val > 0.0:
        return user_val, "costo operativo personalizado"
    if fees["roundtrip_pct"] > 0.0:
        return (
            fees["roundtrip_pct"],
            f"comisión por defecto {exchange.upper()} (maker {fees['maker_pct']:.2f}% + taker {fees['taker_pct']:.2f}%)",
        )
    return 0.0, f"comisión base {exchange.upper()} (0.00%)"


# Detector defaults. These are intentionally simple threshold-based configs.
DETECTORS: Dict[str, Any] = {
    "volatility": {
        "enabled": _env_bool("DETECTOR_VOLATILITY_ENABLED", True),
        # percent (fraction) threshold on price stddev / mean to consider volatile
        "stddev_pct_threshold": _env_float("DETECTOR_VOLATILITY_STDDEV_PCT", 0.02),
        "min_samples": _env_int("DETECTOR_VOLATILITY_MIN_SAMPLES", 50),
        "debounce_seconds": _env_int("DETECTOR_VOLATILITY_DEBOUNCE", 300),
    },
    "liquidity": {
        "enabled": _env_bool("DETECTOR_LIQUIDITY_ENABLED", True),
        # absolute volume thresholds per pair over the window
        "buy_volume_threshold": _env_float("DETECTOR_LIQUIDITY_BUY_VOL", 10.0),
        "sell_volume_threshold": _env_float("DETECTOR_LIQUIDITY_SELL_VOL", 10.0),
        "debounce_seconds": _env_int("DETECTOR_LIQUIDITY_DEBOUNCE", 300),
    },
    "merchant": {
        "enabled": _env_bool("DETECTOR_MERCHANT_ENABLED", True),
        # count of ads from the same merchant in recent seconds to flag
        "activity_count_threshold": _env_int("DETECTOR_MERCHANT_COUNT", 20),
        "activity_window_seconds": _env_int("DETECTOR_MERCHANT_WINDOW", 300),
        "debounce_seconds": _env_int("DETECTOR_MERCHANT_DEBOUNCE", 300),
    },
    "merchant_intelligence": {
        "enabled": _env_bool("MERCHANT_INTEL_ENABLED", True),
        "weight_frequency": _env_float("MERCHANT_W_FREQ", 0.4),
        "weight_persistence": _env_float("MERCHANT_W_PERSIST", 0.3),
        "weight_relist": _env_float("MERCHANT_W_RELIST", 0.3),
        "history_days": _env_int("MERCHANT_HISTORY_DAYS", 7),
        "top_n_to_track": _env_int("MERCHANT_TRACK_TOP", 50),
    },
    "depth": {
        "enabled": _env_bool("DEPTH_WALL_ENABLED", True),
        # Umbral en USDT para considerar un anuncio como "muro"
        "wall_threshold_usdt": _env_float("DEPTH_WALL_MIN", 25000.0),
        # Factor multiplicador sobre el promedio de volumen del top 10
        "wall_multiplier": _env_float("DEPTH_WALL_MULT", 3.0),
    }
}


def load_extra_from_env() -> None:
    """Optional: load a JSON blob from `DETECTORS_CONFIG_JSON` env var to override.

    Example: export DETECTORS_CONFIG_JSON='{"volatility": {"stddev_pct_threshold": 0.03}}'
    """
    blob = os.getenv("DETECTORS_CONFIG_JSON")
    if not blob:
        return
    try:
        data = json.loads(blob)
        for k, v in data.items():
            if k in DETECTORS and isinstance(v, dict):
                DETECTORS[k].update(v)
    except Exception:
        # be permissive; callers can log if they want
        pass


# run-time load
load_extra_from_env()


def get_config() -> Dict[str, Any]:
    return {
        "window_seconds": WINDOW_SECONDS,
        "ingest_min_rows": INGEST_MIN_ROWS,
        "detectors": DETECTORS,
    }


# Unified CONFIG — single source of truth for the entire application.
# Previously duplicated in telegram_bot_main.py and scripts/run_notifier.py.
CONFIG = {
    "pares": [
        "USDT-COP",
        "USDT-VES",
        "USDT-CLP",
        "USDT-ARS",
        "USDT-PEN",
        "USDT-MXN",
        "USDC-COP",
    ],
    "assets": ["USDT", "USDC"],
    "monedas": {
        "COP": {"rows": 20, "page": 5},
        "VES": {"rows": 20, "page": 5},
        "CLP": {"rows": 20, "page": 5},
        "ARS": {"rows": 20, "page": 5},
        "PEN": {"rows": 20, "page": 5},
        "MXN": {"rows": 20, "page": 5},
    },
    "filas_tasa_remesa": 5,
    "ponderacion_volumen": True,
    "limite_outlier": 0.025,
    "umbral_volatilidad": 3,
    "bybit_page_size": 50,
    "bybit_timeout": 10,
}

__all__ = ["get_config", "RAM_WINDOW_HOURS", "WINDOW_SECONDS", "INGEST_MIN_ROWS", "DETECTORS", "CONFIG"]


# --- Migrated from config.py ---
# config.py
import os
from datetime import datetime
import logging

# Cargar variables del entorno (.env) si está disponible
try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    # dotenv no instalado en el entorno de pruebas; asumimos variables de entorno externas
    pass

# Variables globales
BOT_TOKEN = os.getenv("BOT_TOKEN")
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY") # Safe load, no hardcoded fallbacks
CHAT_ID = os.getenv("CHAT_ID")
OWNER_ID = os.getenv("OWNER_ID")
PRIVATE_ID = os.getenv("PRIVATE_ID")  # opcional, por seguridad
DATA_PATH = os.path.join(os.getcwd(), "data")
SNAPSHOT_PATH = os.path.join(DATA_PATH, "snapshots")
ADS_PATH = os.path.join(DATA_PATH, "ads")

# Formateo numérico uniforme
def fmt(num, dec=1):
    try:
        return f"{float(num):.{dec}f}"
    except (TypeError, ValueError):
        return num

# Logger simple
def get_logger(name="bot"):
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler()
        formatter = logging.Formatter(
            "%(asctime)s | %(levelname)s | %(message)s", "%Y-%m-%d %H:%M:%S"
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
    return logger

log = get_logger()
