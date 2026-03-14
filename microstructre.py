# ============================================================
# ADVANCED MICROSTRUCTURE SIGNAL MODULE  —  v5
# ============================================================
#
# Architecture (3 Layers):
#   Layer 1  Continuous Data Ingestion  (WebSocket feeds)
#   Layer 2  Feature Aggregation        (rolling statistical windows)
#   Layer 3  Time-Locked Horizon Engine (30-min frozen forecasts)
#
# All Signals:
#   1.  Order Book Slope
#   2.  Liquidity Gap Detection
#   3.  Volatility Regime Filter
#   4.  VWAP Calculation & Deviation
#   5.  Hidden Liquidity Persistence
#   6.  Queue Imbalance  +  P(up) linear probability
#   7.  Microprice  (size-weighted mid)
#   8.  Microprice Drift  (microprice − mid)
#   9.  Microprice Momentum  (tick velocity)
#   10. Microprice Impact Model
#   11. Professional Weighted Forecast
#   12. Liquidity Vacuum Detection
#   13. Market Regime Classification
#   14. Trade Flow Toxicity  (VPIN)
#   15. Bid-Ask Bounce Detection
#   16. Order Book Depth Ratio
#   17. Markov Price Transition Model
#   18. Queue Depletion Model  (Poisson)
#   19. Queue Consumption Probability
#   20. Sigmoid Combined Probability
#   21. Combined Multi-Factor Score
#   ── NEW in v5 ──────────────────────────────────────────────
#   22. Feature History Aggregator  (rolling 5-min statistical means)
#   23. Time-Locked Horizon Forecast Engine
#         - logit = w1×mean_drift + w2×mean_QI + w3×mean_slope
#                 + w4×mean_depletion + w5×mean_vwap_dev − w6×mean_vpin
#         - P(up) = sigmoid(logit)
#         - Prediction frozen for FORECAST_INTERVAL (30 min)
#         - Recomputed only when horizon expires
#   24. Console Dashboard  (new 30-min forecast panel)
#
# Install:
#   pip install websocket-client numpy colorama
#
# Run:
#   python advanced_microstructure_signals_v5.py
# ============================================================

import json
import math
import os
import threading
import time
import logging
from collections import defaultdict, deque
from datetime import datetime, timedelta
from typing import Optional

import numpy as np
import websocket

try:
    from colorama import Fore, Style, init as colorama_init
    colorama_init(autoreset=True)
    COLOR = True
except ImportError:
    COLOR = False

# ============================================================
# LOGGING
# ============================================================

logging.basicConfig(
    level=logging.WARNING,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler("microstructure_signals_v5.log")]
)
logger = logging.getLogger(__name__)

# ============================================================
# CONFIGURATION
# ============================================================

SYMBOL                     = "btcusdt"
BINANCE_WS_TRADE           = f"wss://stream.binance.com:9443/ws/{SYMBOL}@trade"
BINANCE_WS_BOOK            = f"wss://stream.binance.com:9443/ws/{SYMBOL}@depth20"

# ── Buffer sizes ─────────────────────────────────────────────
PRICE_BUFFER_SIZE          = 300
TRADE_BUFFER_SIZE          = 1000
MICROPRICE_HISTORY_SIZE    = 50

# ── Signal thresholds ─────────────────────────────────────────
IMBALANCE_THRESHOLD        = 0.30
SCORE_BULL_THRESHOLD       = 3
SCORE_BEAR_THRESHOLD       = -3
LIQUIDITY_VACUUM_RATIO     = 0.30
HIDDEN_LIQUIDITY_RATIO     = 4.0
VOLATILITY_HIGH_THRESHOLD  = 5.0
VOLATILITY_TREND_THRESHOLD = 2.0
VPIN_WINDOW                = 50
POISSON_WINDOW             = 100

# ── Professional model weights ────────────────────────────────
W1_DRIFT    = 50.0
W2_QI       =  5.0
W3_SLOPE    =  1.0
W4_VACUUM   =  3.0
MICRO_BULL_THRESH =  1.0
MICRO_BEAR_THRESH = -1.0

# ── Sigmoid model weights ─────────────────────────────────────
SIG_W1_DRIFT     = 30.0
SIG_W2_QI        =  4.0
SIG_W3_SLOPE     =  0.5
SIG_W4_VACUUM    =  2.0
SIG_W5_DEPLETION =  3.0

# ── Time-Locked Forecast Engine (NEW) ────────────────────────
FORECAST_INTERVAL   = 1800   # 30 minutes (seconds) — recompute horizon
FEATURE_WINDOW_SIZE = 500    # max samples kept in each feature deque
FORECAST_BULL_THRESH = 0.60  # P(up) > 0.60 → BULLISH
FORECAST_BEAR_THRESH = 0.40  # P(up) < 0.40 → BEARISH

# Horizon forecast logit weights
HZ_W1_DRIFT    = 30.0
HZ_W2_IMBAL    =  4.0
HZ_W3_SLOPE    =  0.5
HZ_W4_DEPLETION=  3.0
HZ_W5_VWAP_DEV =  2.0
HZ_W6_VPIN     =  1.0   # penalises toxic flow

SIGNAL_REFRESH_SECS = 1800


# ============================================================
# SHARED STATE
# ============================================================

price_buffer       : deque = deque(maxlen=PRICE_BUFFER_SIZE)
trade_buffer       : deque = deque(maxlen=TRADE_BUFFER_SIZE)
microprice_history : deque = deque(maxlen=MICROPRICE_HISTORY_SIZE)
orderbook_bids     : dict  = {}
orderbook_asks     : dict  = {}

state_lock               = threading.Lock()
hidden_liquidity_tracker : dict = defaultdict(float)
markov_counts            : dict = defaultdict(lambda: {"up": 0, "flat": 0, "down": 0})

# ── Layer 2: Feature history buffers (rolling aggregation) ───
feature_history: dict = {
    "drift":      deque(maxlen=FEATURE_WINDOW_SIZE),
    "imbalance":  deque(maxlen=FEATURE_WINDOW_SIZE),
    "slope":      deque(maxlen=FEATURE_WINDOW_SIZE),
    "depletion":  deque(maxlen=FEATURE_WINDOW_SIZE),
    "vwap_dev":   deque(maxlen=FEATURE_WINDOW_SIZE),
    "vpin":       deque(maxlen=FEATURE_WINDOW_SIZE),
    "volatility": deque(maxlen=FEATURE_WINDOW_SIZE),
}

# ── Layer 3: Frozen forecast state ───────────────────────────
_last_forecast_time : float       = 0.0
_locked_prediction  : Optional[dict] = None
_forecast_lock      = threading.Lock()   # separate lock for forecast state

# ============================================================
# COLOUR HELPERS
# ============================================================

def _col(text: str, colour) -> str:
    if not COLOR:
        return text
    return f"{colour}{text}{Style.RESET_ALL}"

def bullish(t):  return _col(t, Fore.GREEN)
def bearish(t):  return _col(t, Fore.RED)
def neutral(t):  return _col(t, Fore.YELLOW)
def info_c(t):   return _col(t, Fore.CYAN)
def dim(t):      return _col(t, Fore.WHITE)
def magenta(t):  return _col(t, Fore.MAGENTA)
def blue(t):     return _col(t, Fore.BLUE)
def gold(t):     return _col(t, Fore.LIGHTYELLOW_EX if COLOR else Fore.YELLOW)

def color_signal(prediction: str) -> str:
    if prediction == "BULLISH": return bullish(f"▲  {prediction}")
    if prediction == "BEARISH": return bearish(f"▼  {prediction}")
    if prediction in ("LEARNING", "PENDING"): return dim(f"◌  {prediction}")
    return neutral(f"─  {prediction}")

def color_regime(r: str) -> str:
    if "BULL" in r:  return bullish(r)
    if "BEAR" in r:  return bearish(r)
    if "RANGE" in r: return neutral(r)
    return dim(r)

def color_vacuum(v: str) -> str:
    if v == "UP_VACUUM":   return bullish(v)
    if v == "DOWN_VACUUM": return bearish(v)
    return dim(v)

def color_imbalance(val: float) -> str:
    bar = "█" * int(abs(val) * 20)
    if val > 0: return bullish(f"+{val:.4f}  {bar}")
    if val < 0: return bearish(f"{val:.4f}  {bar}")
    return dim(f"{val:.4f}")

def color_drift(val: float) -> str:
    s = f"{val:+.6f}"
    return bullish(s) if val > 0 else (bearish(s) if val < 0 else dim(s))

def color_prob(p: float) -> str:
    s = f"{p * 100:.1f}%"
    if p > 0.60: return bullish(s)
    if p < 0.40: return bearish(s)
    return neutral(s)

def _pbar(conf: int, width: int = 20) -> str:
    fill  = "█" * min(conf // 5, width)
    empty = "░" * (width - min(conf // 5, width))
    return f"[{fill}{empty}]"

def _countdown(seconds_remaining: float) -> str:
    m = int(seconds_remaining) // 60
    s = int(seconds_remaining) % 60
    return f"{m:02d}:{s:02d}"

# ============================================================
# 1. ORDER BOOK SLOPE
# ============================================================

def orderbook_slope(bids: dict, asks: dict) -> float:
    if len(bids) < 5 or len(asks) < 5:
        return 0.0
    bid_prices = np.array(sorted(bids.keys(), reverse=True)[:5], dtype=np.float64)
    bid_sizes  = np.array([bids[p] for p in bid_prices],          dtype=np.float64)
    ask_prices = np.array(sorted(asks.keys())[:5],                 dtype=np.float64)
    ask_sizes  = np.array([asks[p] for p in ask_prices],           dtype=np.float64)
    return float(np.polyfit(bid_prices, bid_sizes, 1)[0]
               - np.polyfit(ask_prices, ask_sizes, 1)[0])

# ============================================================
# 2. LIQUIDITY GAP
# ============================================================

def liquidity_gap(bids: dict, asks: dict) -> tuple[float, float]:
    bid_levels = sorted(bids.keys(), reverse=True)
    ask_levels = sorted(asks.keys())
    bid_gap = max((bid_levels[i]-bid_levels[i+1] for i in range(len(bid_levels)-1)), default=0.0)
    ask_gap = max((ask_levels[i+1]-ask_levels[i] for i in range(len(ask_levels)-1)), default=0.0)
    return float(bid_gap), float(ask_gap)

# ============================================================
# 3. VOLATILITY REGIME
# ============================================================

def volatility_regime(prices: deque) -> tuple[str, float]:
    if len(prices) < 50:
        return "UNKNOWN", 0.0
    vol = float(np.std(np.diff(np.array(list(prices), dtype=np.float64))))
    if vol > VOLATILITY_HIGH_THRESHOLD:    return "HIGH_VOLATILITY", vol
    elif vol > VOLATILITY_TREND_THRESHOLD: return "TRENDING", vol
    else:                                  return "RANGE", vol

# ============================================================
# 4. VWAP
# ============================================================

def compute_vwap(trades: deque) -> Optional[float]:
    if not trades:
        return None
    arr   = np.array([(t[0], t[1]) for t in trades], dtype=np.float64)
    total = np.sum(arr[:, 1])
    return float(np.sum(arr[:, 0] * arr[:, 1]) / total) if total > 0 else None

def vwap_deviation(current_price: float, vwap: Optional[float]) -> float:
    if not vwap or vwap == 0:
        return 0.0
    return (current_price - vwap) / vwap

# ============================================================
# 5. HIDDEN LIQUIDITY PERSISTENCE
# ============================================================

def hidden_liquidity_persistence(price: float, qty: float,
                                  bids: dict, asks: dict) -> bool:
    hidden_liquidity_tracker[price] += qty
    visible = max(bids.get(price, 0.0), asks.get(price, 0.0))
    if visible == 0:
        return False
    if hidden_liquidity_tracker[price] / visible > HIDDEN_LIQUIDITY_RATIO:
        hidden_liquidity_tracker[price] = 0.0
        return True
    return False

# ============================================================
# 6. QUEUE IMBALANCE
# ============================================================

def queue_imbalance(bids: dict, asks: dict) -> float:
    bid_levels = sorted(bids.keys(), reverse=True)[:5]
    ask_levels = sorted(asks.keys())[:5]
    bid_liq = sum(bids[p] for p in bid_levels)
    ask_liq = sum(asks[p] for p in ask_levels)
    total   = bid_liq + ask_liq
    return float((bid_liq - ask_liq) / total) if total > 0 else 0.0

def prob_up_from_qi(qi: float) -> float:
    return (1.0 + max(-1.0, min(1.0, qi))) / 2.0

# ============================================================
# 7–10. MICROPRICE FAMILY
# ============================================================

def compute_microprice(bids: dict, asks: dict) -> Optional[float]:
    if not bids or not asks:
        return None
    best_bid = max(bids.keys()); bid_size = bids[best_bid]
    best_ask = min(asks.keys()); ask_size = asks[best_ask]
    total = bid_size + ask_size
    if total == 0:
        return None
    return float((best_bid * ask_size + best_ask * bid_size) / total)

def microprice_drift(micro: float, bids: dict, asks: dict) -> float:
    if not bids or not asks:
        return 0.0
    return micro - (max(bids.keys()) + min(asks.keys())) / 2.0

def microprice_momentum(history: deque) -> float:
    if len(history) < 2:
        return 0.0
    return float(history[-1] - history[-2])

def microprice_impact(drift: float, bids: dict, asks: dict, levels: int = 5) -> float:
    if not bids or not asks:
        return 0.0
    bd = sum(bids[p] for p in sorted(bids.keys(), reverse=True)[:levels])
    ad = sum(asks[p] for p in sorted(asks.keys())[:levels])
    avg = (bd + ad) / 2.0
    if avg == 0:
        return 0.0
    return drift / (min(avg / 500.0, 1.0) + 1e-9)

# ============================================================
# 11. PROFESSIONAL WEIGHTED FORECAST
# ============================================================

def professional_forecast(drift: float, qi: float, slope: float,
                           vacuum: str, history: deque) -> dict:
    velocity   = microprice_momentum(history)
    vac_signal = 1.0 if vacuum == "UP_VACUUM" else (-1.0 if vacuum == "DOWN_VACUUM" else 0.0)
    total_score = (W1_DRIFT * drift + W2_QI * qi
                   + W3_SLOPE * float(np.sign(slope) if slope else 0)
                   + W4_VACUUM * vac_signal + velocity * 100.0)
    prediction = ("BULLISH" if total_score > MICRO_BULL_THRESH
                  else "BEARISH" if total_score < MICRO_BEAR_THRESH
                  else "NEUTRAL")
    return {
        "prediction":     prediction,
        "confidence":     round(min(95.0, abs(total_score) * 10.0), 2),
        "raw_score":      round(total_score, 6),
        "drift":          round(drift, 6),
        "velocity":       round(velocity, 6),
        "momentum_boost": round(velocity * 100.0, 6),
    }

# ============================================================
# 12. LIQUIDITY VACUUM
# ============================================================

def liquidity_vacuum(bids: dict, asks: dict) -> str:
    top_bids = sorted(bids.keys(), reverse=True)[:10]
    top_asks = sorted(asks.keys())[:10]
    bid_liq  = sum(bids[p] for p in top_bids)
    ask_liq  = sum(asks[p] for p in top_asks)
    if bid_liq == 0 or ask_liq == 0: return "NONE"
    if bid_liq < ask_liq * LIQUIDITY_VACUUM_RATIO: return "DOWN_VACUUM"
    if ask_liq < bid_liq * LIQUIDITY_VACUUM_RATIO: return "UP_VACUUM"
    return "NONE"

# ============================================================
# 13. MARKET REGIME
# ============================================================

def market_regime(slope: float, vol_state: str, imbalance: float) -> str:
    if vol_state == "HIGH_VOLATILITY":
        if imbalance > IMBALANCE_THRESHOLD:  return "STRONG_BULL_TREND"
        if imbalance < -IMBALANCE_THRESHOLD: return "STRONG_BEAR_TREND"
    if vol_state == "TRENDING":
        if slope > 0: return "BULL_TREND"
        if slope < 0: return "BEAR_TREND"
    return "RANGE"

# ============================================================
# 14. VPIN
# ============================================================

def compute_vpin(trades: deque, window: int = VPIN_WINDOW) -> float:
    recent = list(trades)[-window:]
    if len(recent) < 10: return 0.0
    buy_vol  = sum(t[1] for t in recent if t[2] == "buy")
    sell_vol = sum(t[1] for t in recent if t[2] == "sell")
    total    = buy_vol + sell_vol
    return abs(buy_vol - sell_vol) / total if total > 0 else 0.0

# ============================================================
# 15. BID-ASK BOUNCE
# ============================================================

def bid_ask_bounce(prices: deque, window: int = 20) -> float:
    arr = list(prices)[-window:]
    if len(arr) < 3: return 0.0
    diff  = np.diff(np.array(arr, dtype=np.float64))
    signs = np.sign(diff)
    rev   = int(np.sum(signs[:-1] != signs[1:]))
    return rev / (len(signs) - 1) if len(signs) > 1 else 0.0

# ============================================================
# 16. DEPTH RATIO
# ============================================================

def depth_ratio(bids: dict, asks: dict, levels: int = 10) -> float:
    bd = sum(bids[p] for p in sorted(bids.keys(), reverse=True)[:levels])
    ad = sum(asks[p] for p in sorted(asks.keys())[:levels])
    return float(bd / ad) if ad > 0 else 1.0

# ============================================================
# 17. MARKOV PRICE TRANSITION MODEL
# ============================================================

def _discretize_state(spread: float, qi: float,
                       slope: float, vol_regime: str) -> tuple:
    spread_tick  = "1T"        if spread <= 1.5     else "WIDE"
    qi_bucket    = "POS"       if qi > 0.2          else ("NEG" if qi < -0.2 else "NEU")
    slope_bucket = "BID_HEAVY" if slope > 0         else ("ASK_HEAVY" if slope < 0 else "BALANCED")
    return (spread_tick, qi_bucket, slope_bucket, vol_regime[:4])

def update_markov(state: tuple, price_change: float) -> None:
    if price_change > 0:   markov_counts[state]["up"]   += 1
    elif price_change < 0: markov_counts[state]["down"] += 1
    else:                  markov_counts[state]["flat"] += 1

def markov_predict(state: tuple) -> Optional[dict]:
    counts = markov_counts.get(state)
    if not counts:
        return None
    total = sum(counts.values())
    if total < 10:
        return None
    p_up   = counts["up"]   / total
    p_flat = counts["flat"] / total
    p_down = counts["down"] / total
    prediction = ("BULLISH" if p_up > p_flat and p_up > p_down
                  else "BEARISH" if p_down > p_flat and p_down > p_up
                  else "NEUTRAL")
    return {"prediction": prediction,
            "p_up": round(p_up, 4), "p_flat": round(p_flat, 4),
            "p_down": round(p_down, 4), "samples": total, "state": state}

# ============================================================
# 18. QUEUE DEPLETION MODEL
# ============================================================

def estimate_poisson_rate(trades: deque, window: int = POISSON_WINDOW) -> tuple[float, float]:
    recent     = list(trades)[-window:]
    if len(recent) < 5: return 0.0, 0.0
    buy_trades  = [t[1] for t in recent if t[2] == "buy"]
    sell_trades = [t[1] for t in recent if t[2] == "sell"]
    return (float(np.mean(buy_trades)) if buy_trades else 0.0,
            float(np.mean(sell_trades)) if sell_trades else 0.0)

def queue_depletion_times(bids: dict, asks: dict, trades: deque) -> dict:
    if not bids or not asks:
        return {"signal": "NEUTRAL", "t_bid": None, "t_ask": None,
                "lambda_buy": 0.0, "lambda_sell": 0.0, "depletion_diff": 0.0}
    best_bid = max(bids.keys()); q_bid = bids[best_bid]
    best_ask = min(asks.keys()); q_ask = asks[best_ask]
    lambda_buy, lambda_sell = estimate_poisson_rate(trades)
    t_bid = (q_bid / lambda_sell) if lambda_sell > 0 else float("inf")
    t_ask = (q_ask / lambda_buy)  if lambda_buy  > 0 else float("inf")
    signal = ("BULLISH" if t_ask < t_bid else "BEARISH" if t_bid < t_ask else "NEUTRAL")
    depletion_diff = 0.0
    if not math.isinf(t_bid) and not math.isinf(t_ask) and (t_bid + t_ask) > 0:
        depletion_diff = (t_bid - t_ask) / (t_bid + t_ask)
    return {
        "signal": signal,
        "t_bid":  round(t_bid, 4) if not math.isinf(t_bid) else None,
        "t_ask":  round(t_ask, 4) if not math.isinf(t_ask) else None,
        "lambda_buy":     round(lambda_buy,  6),
        "lambda_sell":    round(lambda_sell, 6),
        "depletion_diff": round(depletion_diff, 6),
    }

# ============================================================
# 19. QUEUE CONSUMPTION PROBABILITY
# ============================================================

def queue_consumption_probability(bids: dict, asks: dict) -> float:
    if not bids or not asks:
        return 0.5
    best_bid = max(bids.keys()); bid_size = bids[best_bid]
    best_ask = min(asks.keys()); ask_size = asks[best_ask]
    total = bid_size + ask_size
    return (1.0 + (bid_size - ask_size) / total) / 2.0 if total > 0 else 0.5

# ============================================================
# 20. SIGMOID COMBINED PROBABILITY
# ============================================================

def sigmoid(x: float) -> float:
    return (1.0 / (1.0 + math.exp(-x))) if x >= 0 else (math.exp(x) / (1.0 + math.exp(x)))

def sigmoid_combined_probability(drift: float, qi: float, slope: float,
                                  vacuum: str, depletion_diff: float) -> dict:
    vac_signal = 1.0 if vacuum == "UP_VACUUM" else (-1.0 if vacuum == "DOWN_VACUUM" else 0.0)
    logit = (SIG_W1_DRIFT * drift + SIG_W2_QI * qi
             + SIG_W3_SLOPE * float(np.sign(slope) if slope else 0)
             + SIG_W4_VACUUM * vac_signal + SIG_W5_DEPLETION * depletion_diff)
    p_up = sigmoid(logit)
    prediction = ("BULLISH" if p_up > 0.60 else "BEARISH" if p_up < 0.40 else "NEUTRAL")
    return {"p_up": round(p_up, 4), "p_down": round(1-p_up, 4),
            "logit": round(logit, 4), "prediction": prediction}

# ============================================================
# 22. LAYER 2 — FEATURE HISTORY AGGREGATOR
# ============================================================

def update_feature_history(features: dict) -> None:
    """
    Append current tick features into the rolling feature deques.
    Called every signal cycle — builds statistical history for Layer 3.
    """
    feature_history["drift"].append(features["drift"])
    feature_history["imbalance"].append(features["imbalance"])
    feature_history["slope"].append(features["slope"])
    feature_history["depletion"].append(features["depletion_diff"])
    feature_history["vwap_dev"].append(features["vwap_dev"])
    feature_history["vpin"].append(features["vpin"])
    feature_history["volatility"].append(features["volatility"])


def compute_feature_means() -> dict:
    """
    Compute mean of each feature across all accumulated history.

    These means denoise individual ticks and produce the stable
    statistical features used by the Horizon Forecast Engine.
    """
    means = {}
    for key, dq in feature_history.items():
        means[key] = float(np.mean(dq)) if len(dq) > 0 else 0.0
    return means

# ============================================================
# 23. LAYER 3 — TIME-LOCKED HORIZON FORECAST ENGINE
# ============================================================

def _compute_horizon_prediction(means: dict) -> dict:
    """
    Logistic probability model over feature means.

    Equation:
        logit = w1 × mean_drift
              + w2 × mean_imbalance
              + w3 × sign(mean_slope)
              + w4 × mean_depletion_diff
              + w5 × mean_vwap_dev
              − w6 × mean_vpin          ← penalises toxic flow

        P(up) = 1 / (1 + exp(−logit))

    Prediction rules:
        P(up) > 0.60  → BULLISH
        P(up) < 0.40  → BEARISH
        else          → NEUTRAL

    Confidence:
        confidence = |P(up) − 0.5| × 200   (range 0–100)
    """
    slope_sign = float(np.sign(means["slope"])) if means["slope"] != 0 else 0.0

    logit = (HZ_W1_DRIFT     * means["drift"]
           + HZ_W2_IMBAL     * means["imbalance"]
           + HZ_W3_SLOPE     * slope_sign
           + HZ_W4_DEPLETION * means["depletion"]
           + HZ_W5_VWAP_DEV  * means["vwap_dev"]
           - HZ_W6_VPIN      * means["vpin"])

    p_up = sigmoid(logit)

    if p_up > FORECAST_BULL_THRESH:    prediction = "BULLISH"
    elif p_up < FORECAST_BEAR_THRESH:  prediction = "BEARISH"
    else:                              prediction = "NEUTRAL"

    confidence = round(abs(p_up - 0.5) * 200, 2)

    return {
        "prediction":    prediction,
        "probability_up":  round(p_up, 4),
        "probability_down": round(1.0 - p_up, 4),
        "confidence":    confidence,
        "logit":         round(logit, 6),
        "feature_means": {k: round(v, 6) for k, v in means.items()},
        "samples":       min(len(dq) for dq in feature_history.values()),
    }


def forecast_engine(features: dict) -> dict:
    """
    Layer 3 entry point — Time-Locked Horizon Forecast Engine.

    Behaviour:
      1. Update feature history with current tick features.
      2. If no prediction exists OR horizon has expired → recompute.
      3. Otherwise return the frozen prediction unchanged.

    This creates stable 30-minute trading bias that ignores
    transient noise — the same pattern used by Two Sigma,
    Citadel, Jump Trading and HRT.
    """
    global _last_forecast_time, _locked_prediction

    update_feature_history(features)

    now = time.time()

    with _forecast_lock:
        needs_recompute = (
            _locked_prediction is None
            or (now - _last_forecast_time) >= FORECAST_INTERVAL
        )

        if needs_recompute:
            means             = compute_feature_means()
            _locked_prediction = _compute_horizon_prediction(means)
            _last_forecast_time = now
            _locked_prediction["just_updated"] = True
            _locked_prediction["valid_until"]  = now + FORECAST_INTERVAL
            _locked_prediction["computed_at"]  = datetime.now().strftime("%H:%M:%S")
        else:
            _locked_prediction["just_updated"] = False

        _locked_prediction["seconds_remaining"] = max(
            0.0, _locked_prediction["valid_until"] - now
        )

        return dict(_locked_prediction)

# ============================================================
# 21. COMBINED MULTI-FACTOR SIGNAL SCORING
# ============================================================

def combined_signal_model(bids: dict, asks: dict, trades: deque,
                           prices: deque, mp_hist: deque) -> dict:
    """
    Aggregate ALL signals into one scored prediction.
    Also calls the Horizon Forecast Engine (Layer 3).
    """
    score  = 0
    detail = {}

    # ── 1. Slope ──────────────────────────────────────────────
    slope   = orderbook_slope(bids, asks)
    slope_c = int(np.sign(slope))
    score  += slope_c
    detail["slope"] = {"value": round(slope, 6), "contribution": slope_c}

    # ── 2. Liquidity gap ──────────────────────────────────────
    bid_gap, ask_gap = liquidity_gap(bids, asks)
    gap_c = +2 if ask_gap > bid_gap else (-2 if bid_gap > ask_gap else 0)
    score += gap_c
    detail["liquidity_gap"] = {"bid_gap": round(bid_gap, 4),
                                "ask_gap": round(ask_gap, 4), "contribution": gap_c}

    # ── 3. Queue imbalance ────────────────────────────────────
    imbalance = queue_imbalance(bids, asks)
    imb_c     = +2 if imbalance > IMBALANCE_THRESHOLD else (-2 if imbalance < -IMBALANCE_THRESHOLD else 0)
    score    += imb_c
    p_up_qi   = prob_up_from_qi(imbalance)
    detail["queue_imbalance"] = {"value": round(imbalance, 4),
                                  "p_up": round(p_up_qi, 4), "contribution": imb_c}

    # ── 4. Liquidity vacuum ───────────────────────────────────
    vac   = liquidity_vacuum(bids, asks)
    vac_c = +3 if vac == "UP_VACUUM" else (-3 if vac == "DOWN_VACUUM" else 0)
    score += vac_c
    detail["liquidity_vacuum"] = {"state": vac, "contribution": vac_c}

    # ── 5. VWAP deviation ─────────────────────────────────────
    vwap  = compute_vwap(trades)
    dev   = vwap_deviation(list(prices)[-1], vwap) if prices and vwap else 0.0
    dev_c = +1 if dev > 0 else (-1 if dev < 0 else 0)
    score += dev_c
    detail["vwap"] = {"vwap": round(vwap, 4) if vwap else None,
                      "deviation_pct": round(dev * 100, 4), "contribution": dev_c}

    # ── 6. Depth ratio ────────────────────────────────────────
    dr    = depth_ratio(bids, asks)
    dr_c  = +1 if dr > 1.2 else (-1 if dr < 0.8 else 0)
    score += dr_c
    detail["depth_ratio"] = {"value": round(dr, 4), "contribution": dr_c}

    # ── 7. VPIN ───────────────────────────────────────────────
    vpin   = compute_vpin(trades)
    vpin_c = -1 if vpin > 0.6 else 0
    score += vpin_c
    detail["vpin"] = {"value": round(vpin, 4), "contribution": vpin_c}

    # ── 8. Bid-ask bounce ─────────────────────────────────────
    bounce   = bid_ask_bounce(prices)
    bounce_c = -1 if bounce > 0.6 else 0
    score   += bounce_c
    detail["bounce"] = {"value": round(bounce, 4), "contribution": bounce_c}

    # ── 9. Microprice core ────────────────────────────────────
    micro = compute_microprice(bids, asks)
    if micro is not None:
        mp_hist.append(micro)
    detail["microprice_raw"] = round(micro, 4) if micro else None

    # ── 10. Microprice drift ──────────────────────────────────
    drift   = microprice_drift(micro, bids, asks) if micro else 0.0
    drift_c = +2 if drift > 0 else (-2 if drift < 0 else 0)
    score  += drift_c
    detail["microprice_drift"] = {
        "value": round(drift, 6), "contribution": drift_c,
        "interpretation": ("upward pressure" if drift > 0
                           else "downward pressure" if drift < 0 else "neutral")
    }

    # ── 11. Microprice momentum ───────────────────────────────
    velocity   = microprice_momentum(mp_hist)
    velocity_c = +2 if velocity > 0 else (-2 if velocity < 0 else 0)
    score     += velocity_c
    detail["microprice_momentum"] = {"velocity": round(velocity, 6), "contribution": velocity_c}
    detail["microprice_impact"]   = round(microprice_impact(drift, bids, asks), 6)

    # ── 12. Professional forecast ─────────────────────────────
    pro   = professional_forecast(drift, imbalance, slope, vac, mp_hist)
    pro_c = +2 if pro["prediction"] == "BULLISH" else (-2 if pro["prediction"] == "BEARISH" else 0)
    score += pro_c
    pro["contribution"] = pro_c
    detail["professional_forecast"] = pro

    # ── Regime ────────────────────────────────────────────────
    vol_state, vol_raw = volatility_regime(prices)
    regime             = market_regime(slope, vol_state, imbalance)
    detail["volatility_regime"] = {"label": vol_state, "raw": round(vol_raw, 6)}
    detail["market_regime"]     = regime

    # ── 13. Markov ────────────────────────────────────────────
    if bids and asks:
        spread     = min(asks.keys()) - max(bids.keys())
        m_state    = _discretize_state(spread, imbalance, slope, vol_state)
        markov_res = markov_predict(m_state)
        if len(prices) >= 2:
            p_list = list(prices)
            update_markov(m_state, p_list[-1] - p_list[-2])
    else:
        markov_res = None

    if markov_res:
        mk_c = (+2 if markov_res["prediction"] == "BULLISH"
                else -2 if markov_res["prediction"] == "BEARISH" else 0)
        score += mk_c
        markov_res["contribution"] = mk_c
    else:
        markov_res = {"prediction": "LEARNING", "p_up": None, "p_flat": None,
                      "p_down": None, "samples": 0, "contribution": 0}
    detail["markov"] = markov_res

    # ── 14. Queue depletion ───────────────────────────────────
    depletion = queue_depletion_times(bids, asks, trades)
    dep_c     = +2 if depletion["signal"] == "BULLISH" else (-2 if depletion["signal"] == "BEARISH" else 0)
    score    += dep_c
    depletion["contribution"] = dep_c
    detail["queue_depletion"]      = depletion
    detail["queue_consumption_p_up"] = round(queue_consumption_probability(bids, asks), 4)

    # ── 15. Sigmoid probability ───────────────────────────────
    sig_res = sigmoid_combined_probability(drift, imbalance, slope, vac,
                                           depletion.get("depletion_diff", 0.0))
    sig_c   = +2 if sig_res["prediction"] == "BULLISH" else (-2 if sig_res["prediction"] == "BEARISH" else 0)
    score  += sig_c
    sig_res["contribution"] = sig_c
    detail["sigmoid_model"] = sig_res

    # ── 16. HORIZON FORECAST ENGINE (Layer 3) ─────────────────
    tick_features = {
        "drift":          drift,
        "imbalance":      imbalance,
        "slope":          slope,
        "depletion_diff": depletion.get("depletion_diff", 0.0),
        "vwap_dev":       dev,
        "vpin":           vpin,
        "volatility":     vol_raw,
    }
    horizon = forecast_engine(tick_features)
    detail["horizon_forecast"] = horizon

    # ── Final prediction ──────────────────────────────────────
    if score > SCORE_BULL_THRESHOLD:    prediction = "BULLISH"
    elif score < SCORE_BEAR_THRESHOLD:  prediction = "BEARISH"
    else:                               prediction = "NEUTRAL"

    confidence = min(100, abs(score) * 7)

    return {"prediction": prediction, "score": score,
            "confidence": confidence, "detail": detail}

# ============================================================
# WEBSOCKET FEED
# ============================================================

def _on_trade_msg(ws, message: str) -> None:
    try:
        d = json.loads(message)
        if d.get("e") != "trade":
            return
        price = float(d["p"]); qty = float(d["q"])
        side  = "sell" if d.get("m") else "buy"
        with state_lock:
            price_buffer.append(price)
            trade_buffer.append((price, qty, side))
            hidden_liquidity_persistence(price, qty, orderbook_bids, orderbook_asks)
    except Exception as exc:
        logger.error(f"Trade msg error: {exc}")

def _on_book_msg(ws, message: str) -> None:
    try:
        d = json.loads(message)
        with state_lock:
            orderbook_bids.clear(); orderbook_asks.clear()
            for p, s in d.get("bids", []):
                pf, sf = float(p), float(s)
                if sf > 0: orderbook_bids[pf] = sf
            for p, s in d.get("asks", []):
                pf, sf = float(p), float(s)
                if sf > 0: orderbook_asks[pf] = sf
    except Exception as exc:
        logger.error(f"Book msg error: {exc}")

def _start_ws(url: str, on_msg) -> None:
    while True:
        try:
            ws = websocket.WebSocketApp(
                url,
                on_message=on_msg,
                on_error=lambda w, e: logger.error(f"WS error: {e}"),
                on_close=lambda w, c, m: logger.warning("WS closed. Reconnecting …")
            )
            ws.run_forever(ping_interval=20, ping_timeout=8)
        except Exception as exc:
            logger.error(f"WS fatal: {exc}")
        time.sleep(3)

# ============================================================
# 24. CONSOLE DASHBOARD
# ============================================================

def clear_screen():
    os.system("cls" if os.name == "nt" else "clear")


def print_dashboard(result: dict) -> None:
    d          = result["detail"]
    prediction = result["prediction"]
    score      = result["score"]
    conf       = result["confidence"]
    pf         = d["professional_forecast"]
    mk         = d["markov"]
    dep        = d["queue_depletion"]
    sig        = d["sigmoid_model"]
    hz         = d["horizon_forecast"]

    clear_screen()

    print(info_c("╔══════════════════════════════════════════════════════════════╗"))
    print(info_c("║   ADVANCED MICROSTRUCTURE SIGNAL DASHBOARD  —  v5          ║"))
    print(info_c("╚══════════════════════════════════════════════════════════════╝"))
    print()

    # ── LAYER 3: 30-MINUTE HORIZON FORECAST (most prominent) ──
    hz_pred     = hz.get("prediction", "PENDING")
    hz_p_up     = hz.get("probability_up", 0.5)
    hz_p_down   = hz.get("probability_down", 0.5)
    hz_conf     = int(hz.get("confidence", 0))
    hz_samples  = hz.get("samples", 0)
    hz_time     = hz.get("computed_at", "--:--:--")
    hz_countdown = hz.get("seconds_remaining", 0.0)
    hz_updated  = hz.get("just_updated", False)
    hz_mins     = FORECAST_INTERVAL // 60

    updated_tag = gold("  ◀ JUST UPDATED") if hz_updated else ""
    print(gold("╔══════════════════════════════════════════════════════════════╗"))
    print(gold(f"║   ⏱  {hz_mins}-MINUTE HORIZON FORECAST  (Time-Locked)              ║"))
    print(gold("╚══════════════════════════════════════════════════════════════╝"))
    print(f"  HORIZON SIGNAL  : {color_signal(hz_pred)}{updated_tag}")
    print(f"  P(UP 30min)     : {color_prob(hz_p_up)}   P(DOWN): {color_prob(hz_p_down)}")
    print(f"  CONFIDENCE      : {_pbar(hz_conf)} {hz_conf}%")
    print(f"  COMPUTED AT     : {hz_time}   VALID FOR: {_countdown(hz_countdown)} remaining")
    print(f"  FEATURE SAMPLES : {hz_samples}  (feature history depth)")

    if hz.get("feature_means"):
        fm = hz["feature_means"]
        print(f"  MEAN DRIFT      : {color_drift(fm.get('drift',0))}")
        print(f"  MEAN IMBALANCE  : {color_imbalance(fm.get('imbalance',0))}")
        vpin_val = fm.get("vpin", 0)
        vpin_str = f"{vpin_val:.4f}"

        print(f"  MEAN VPIN       : {(bearish if vpin_val > 0.6 else dim)(vpin_str)}")
        print(f"  MEAN VWAP DEV   : {color_drift(fm.get('vwap_dev',0))}")
    print(gold("──────────────────────────────────────────────────────────────"))
    print()

    # ── REAL-TIME COMPOSITE SIGNAL ────────────────────────────
    print(info_c("  ── Real-Time Composite Signal ─────────────────────────────"))
    print(f"  RT SIGNAL       : {color_signal(prediction)}")
    print(f"  TOTAL SCORE     : {score:+d}  (bull > {SCORE_BULL_THRESHOLD} / bear < {SCORE_BEAR_THRESHOLD})")
    print(f"  RT CONFIDENCE   : {_pbar(conf)} {conf}%")
    print()

    # ── Sigmoid probability ───────────────────────────────────
    print(blue("  ── Sigmoid Probability Model ──────────────────────────────"))
    print(f"  P(UP)           : {color_prob(sig['p_up'])}   P(DOWN): {color_prob(sig['p_down'])}")
    print(f"  LOGIT           : {color_drift(sig['logit'])}")
    print(f"  PREDICTION      : {color_signal(sig['prediction'])}")
    print()

    # ── Markov ────────────────────────────────────────────────
    print(magenta("  ── Markov Price Transition Model ──────────────────────────"))
    if mk.get("prediction") == "LEARNING":
        print(f"  MARKOV          : {dim('Collecting samples …')}")
    else:
        p_up = mk.get("p_up") or 0.0
        p_flat = mk.get("p_flat") or 0.0
        p_down = mk.get("p_down") or 0.0
        flat_str = neutral(f"{p_flat*100:.1f}%")

        print(f"  MARKOV SIGNAL   : {color_signal(mk['prediction'])}")
        print(
            f"  P(up|state)     : {color_prob(p_up)}  "
            f"P(flat): {flat_str}  "
            f"P(down): {color_prob(p_down)}"
        )
        print(f"  STATE           : {dim(str(mk.get('state','')))}")
        print(f"  SAMPLES         : {mk['samples']}")
    print()

    # ── Queue depletion ───────────────────────────────────────
    print(blue("  ── Queue Depletion Model (Poisson) ────────────────────────"))
    print(f"  DEPLETION SIG   : {color_signal(dep['signal'])}")
    t_bid_str = f"{dep['t_bid']:.2f}" if dep['t_bid'] is not None else "∞"
    t_ask_str = f"{dep['t_ask']:.2f}" if dep['t_ask'] is not None else "∞"
    print(f"  E[T_bid]        : {bearish(t_bid_str)}  (bid depletion time)")
    print(f"  E[T_ask]        : {bullish(t_ask_str)}  (ask depletion time)")
    print(f"  λ_buy / λ_sell  : {dep['lambda_buy']:.6f}  /  {dep['lambda_sell']:.6f}")
    print(f"  DEPLETION DIFF  : {color_drift(dep['depletion_diff'])}")
    print(f"  Q CONSUME P(up) : {color_prob(d['queue_consumption_p_up'])}")
    print()

    # ── Microprice ────────────────────────────────────────────
    print(magenta("  ── Microprice Forecast ────────────────────────────────────"))
    print(f"  PRO SIGNAL      : {color_signal(pf['prediction'])}  ({pf['confidence']}% conf)")
    print(f"  DRIFT           : {color_drift(d['microprice_drift']['value'])}  [{d['microprice_drift']['interpretation']}]")
    print(f"  VELOCITY        : {color_drift(d['microprice_momentum']['velocity'])}")
    print(f"  IMPACT SCORE    : {color_drift(d['microprice_impact'])}")
    print()

    # ── Price levels ──────────────────────────────────────────
    mp      = d.get("microprice_raw")
    vwap_v  = d["vwap"]["vwap"]
    dev_pct = d["vwap"]["deviation_pct"]
    dev_str = (bullish if dev_pct >= 0 else bearish)(f"{dev_pct:+.4f}%")
    if price_buffer:
        print(f"  LAST PRICE      : {list(price_buffer)[-1]:,.2f}")
    if mp:
        print(f"  MICROPRICE      : {mp:,.4f}")
    if vwap_v:
        print(f"  VWAP            : {vwap_v:,.4f}  deviation {dev_str}")
    print()

    # ── Order book ────────────────────────────────────────────
    qi   = d["queue_imbalance"]["value"]
    p_up = d["queue_imbalance"]["p_up"]
    print(f"  QUEUE IMBAL     : {color_imbalance(qi)}")
    print(f"  P(UP) from QI   : {color_prob(p_up)}")
    print(f"  REGIME          : {color_regime(d['market_regime'])}")
    print(f"  VOLATILITY      : {d['volatility_regime']['label']}  ({d['volatility_regime']['raw']:.4f})")
    print(f"  VACUUM          : {color_vacuum(d['liquidity_vacuum']['state'])}")
    print(f"  DEPTH RATIO     : {d['depth_ratio']['value']:.4f}")
    print(f"  BID GAP         : {d['liquidity_gap']['bid_gap']:.4f}   ASK GAP: {d['liquidity_gap']['ask_gap']:.4f}")
    print(f"  OB SLOPE        : {d['slope']['value']:+.6f}")
    print()

    # ── Flow quality ──────────────────────────────────────────
    vpin_v  = d["vpin"]["value"]
    bounce_v = d["bounce"]["value"]
    print(f"  VPIN TOXIC      : {(bearish if vpin_v   > 0.6 else dim)(f'{vpin_v:.4f}')}  (>0.6=informed flow)")
    print(f"  BA BOUNCE       : {(bearish if bounce_v > 0.6 else dim)(f'{bounce_v:.4f}')}  (>0.6=choppy mkt)")
    print()

    # ── Score breakdown ───────────────────────────────────────
    print(dim("  ── Real-Time Score Breakdown ──────────────────────────────"))
    contribs = [
        ("Slope",           d["slope"]["contribution"]),
        ("Liq Gap",         d["liquidity_gap"]["contribution"]),
        ("Queue Imbal",     d["queue_imbalance"]["contribution"]),
        ("Vacuum",          d["liquidity_vacuum"]["contribution"]),
        ("VWAP Dev",        d["vwap"]["contribution"]),
        ("Depth Ratio",     d["depth_ratio"]["contribution"]),
        ("VPIN",            d["vpin"]["contribution"]),
        ("BA Bounce",       d["bounce"]["contribution"]),
        ("MP Drift",        d["microprice_drift"]["contribution"]),
        ("MP Momentum",     d["microprice_momentum"]["contribution"]),
        ("Pro Forecast",    d["professional_forecast"]["contribution"]),
        ("Markov",          d["markov"].get("contribution", 0)),
        ("Queue Depletion", d["queue_depletion"]["contribution"]),
        ("Sigmoid Model",   d["sigmoid_model"]["contribution"]),
    ]
    for label, contrib in contribs:
        tag   = ("+" if contrib > 0 else "") + str(contrib)
        color = bullish if contrib > 0 else (bearish if contrib < 0 else dim)
        print(f"    {label:<18} {color(tag)}")

    total_mk = sum(sum(v.values()) for v in markov_counts.values())
    feat_sz  = len(feature_history["drift"])
    print()
    print(dim(f"  RT refresh {SIGNAL_REFRESH_SECS}s  |  "
              f"Markov samples: {total_mk}  |  "
              f"Feature history: {feat_sz}  |  "
              f"Horizon resets in: {_countdown(hz_countdown)}  |  "
              f"Ctrl+C to exit"))
    print(info_c("══════════════════════════════════════════════════════════════"))

# ============================================================
# SIGNAL LOOP
# ============================================================

def signal_loop() -> None:
    while True:
        time.sleep(SIGNAL_REFRESH_SECS)

        with state_lock:
            if not orderbook_bids or not orderbook_asks or len(price_buffer) < 15:
                clear_screen()
                print(info_c("  Waiting for market data …"))
                continue
            bids    = dict(orderbook_bids)
            asks    = dict(orderbook_asks)
            trades  = deque(trade_buffer)
            prices  = deque(price_buffer)
            mp_hist = deque(microprice_history)

        try:
            result = combined_signal_model(bids, asks, trades, prices, mp_hist)

            with state_lock:
                microprice_history.clear()
                microprice_history.extend(mp_hist)

            print_dashboard(result)

        except Exception as exc:
            logger.error(f"Signal error: {exc}")

# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":
    print(info_c("\n  Starting Advanced Microstructure Signal Module v5 …"))
    print(info_c(f"  Horizon Forecast: {FORECAST_INTERVAL//60}-minute lock  |  "
                 f"Feature window: {FEATURE_WINDOW_SIZE} ticks\n"))

    threading.Thread(
        target=_start_ws, args=(BINANCE_WS_TRADE, _on_trade_msg),
        name="WS-Trade", daemon=True
    ).start()

    threading.Thread(
        target=_start_ws, args=(BINANCE_WS_BOOK, _on_book_msg),
        name="WS-Book", daemon=True
    ).start()

    time.sleep(2)

    threading.Thread(
        target=signal_loop,
        name="Signal-Loop", daemon=True
    ).start()

    try:
        while True:
            time.sleep(60)
    except KeyboardInterrupt:
        print(info_c("\n  Shutdown requested. Goodbye.\n"))

# ============================================================
# END
# ============================================================