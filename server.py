"""
============================================================
UNIFIED MICROSTRUCTURE SIGNAL ENGINE v3.0
============================================================
Combines:
  • Liquidity Vacuum + Gravity Engine (10 Modules)
  • Flask API Server with WebSocket Binance feeds
  • Combined Signal Model (microprice, VPIN, Markov, Sigmoid)
  • 30-min Horizon Forecast Engine
  • Prediction Audit Engine

Install:
    pip install flask flask-cors websocket-client numpy colorama

Run:
    python server.py

Dashboard: http://localhost:5000
============================================================
"""

# ─────────────────────────────────────────────────────────────
# IMPORTS
# ─────────────────────────────────────────────────────────────

import json
import math
import threading
import time
import logging
import os
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Optional

import numpy as np
import websocket
from flask import Flask, jsonify, render_template_string, send_from_directory
from flask_cors import CORS

# ─────────────────────────────────────────────────────────────
# LOGGING
# ─────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.WARNING,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler("microstructure_server.log")]
)
logger = logging.getLogger(__name__)

# ─────────────────────────────────────────────────────────────
# CONFIGURATION
# ─────────────────────────────────────────────────────────────

SYMBOL                     = "btcusdt"
BINANCE_WS_TRADE           = f"wss://stream.binance.com:9443/ws/{SYMBOL}@trade"
BINANCE_WS_BOOK            = f"wss://stream.binance.com:9443/ws/{SYMBOL}@depth20"

# Order book / engine config
DEPTH_LEVELS               = 20
GAP_THRESHOLD              = 30       # contracts below which a level is "thin"
GAP_WIDTH                  = 4        # consecutive thin levels = vacuum
CLUSTER_MULTIPLIER         = 3.0      # cluster = X × avg liquidity
GRAVITY_DECAY              = 2        # distance exponent for gravity
CANCEL_WINDOW_SEC          = 5.0
LCR_WINDOW_SEC             = 2.0
AGGRESSION_WINDOW          = 100

# Signal & buffer config
PRICE_BUFFER_SIZE          = 300
TRADE_BUFFER_SIZE          = 1000
MICROPRICE_HISTORY_SIZE    = 50

IMBALANCE_THRESHOLD        = 0.30
SCORE_BULL_THRESHOLD       = 3
SCORE_BEAR_THRESHOLD       = -3
LIQUIDITY_VACUUM_RATIO     = 0.30
HIDDEN_LIQUIDITY_RATIO     = 4.0
VOLATILITY_HIGH_THRESHOLD  = 5.0
VOLATILITY_TREND_THRESHOLD = 2.0
VPIN_WINDOW                = 50
POISSON_WINDOW             = 100

# Professional forecast weights
W1_DRIFT  = 50.0; W2_QI = 5.0; W3_SLOPE = 1.0; W4_VACUUM = 3.0
MICRO_BULL_THRESH =  1.0; MICRO_BEAR_THRESH = -1.0

# Sigmoid model weights
SIG_W1_DRIFT = 30.0; SIG_W2_QI = 4.0; SIG_W3_SLOPE = 0.5
SIG_W4_VACUUM = 2.0; SIG_W5_DEPLETION = 3.0

# Horizon forecast config
FORECAST_INTERVAL    = 1800
FEATURE_WINDOW_SIZE  = 500
FORECAST_BULL_THRESH = 0.60
FORECAST_BEAR_THRESH = 0.40

HZ_W1_DRIFT = 30.0; HZ_W2_IMBAL = 4.0; HZ_W3_SLOPE = 0.5
HZ_W4_DEPLETION = 3.0; HZ_W5_VWAP_DEV = 2.0; HZ_W6_VPIN = 1.0

CYCLE_DURATION = 1800   # 30 minutes

# ═════════════════════════════════════════════════════════════
# MODULE 1–10: LIQUIDITY ENGINE CORE
# ═════════════════════════════════════════════════════════════

class Side(Enum):
    BID = "bid"
    ASK = "ask"

class Direction(Enum):
    UP      = "UP"
    DOWN    = "DOWN"
    NEUTRAL = "NEUTRAL"


@dataclass
class PriceLevel:
    price:      float
    size:       float
    side:       Side
    first_seen: float = field(default_factory=time.time)

    @property
    def persistence(self) -> float:
        return time.time() - self.first_seen


@dataclass
class GravityTarget:
    price:        float
    strength:     float
    direction:    Direction
    cluster_size: float


@dataclass
class VacuumZone:
    price_low:   float
    price_high:  float
    gap_length:  int
    avg_deficit: float
    direction:   Direction


@dataclass
class LiquiditySignal:
    """Output of the 10-module liquidity engine per tick."""
    market_state:          str
    gravity_up:            Optional[GravityTarget]
    gravity_down:          Optional[GravityTarget]
    active_gravity:        Optional[GravityTarget]
    vacuum_zone:           Optional[VacuumZone]
    vacuum_score:          float
    vacuum_classification: str
    fragility_score:       float
    fragility_class:       str
    liq_density:           float
    liq_density_class:     str
    cancel_rate:           float
    lcr:                   float
    buyer_pct:             float
    aggression_ratio:      float
    aggression_direction:  Direction
    expected_target:       Optional[float]
    expected_fast:         bool
    gravity_force:         float
    vacuum_force:          float


# ─── Module 1: Order Book ─────────────────────────────────────

class LiquidityOrderBook:
    """Live Level-2 book with persistence tracking per level."""

    def __init__(self, depth: int = DEPTH_LEVELS):
        self.depth = depth
        self.bids: dict[float, PriceLevel] = {}
        self.asks: dict[float, PriceLevel] = {}

    def sync_from_ws(self, raw_bids: dict[float, float], raw_asks: dict[float, float]):
        """Fast sync from raw websocket snapshot (price→size dicts)."""
        now = time.time()
        # Update bids
        for price, size in raw_bids.items():
            if price in self.bids:
                self.bids[price].size = size
            else:
                self.bids[price] = PriceLevel(price=price, size=size, side=Side.BID, first_seen=now)
        for price in list(self.bids.keys()):
            if price not in raw_bids:
                del self.bids[price]
        # Update asks
        for price, size in raw_asks.items():
            if price in self.asks:
                self.asks[price].size = size
            else:
                self.asks[price] = PriceLevel(price=price, size=size, side=Side.ASK, first_seen=now)
        for price in list(self.asks.keys()):
            if price not in raw_asks:
                del self.asks[price]

    def sorted_bids(self) -> list[PriceLevel]:
        return sorted(self.bids.values(), key=lambda x: -x.price)[:self.depth]

    def sorted_asks(self) -> list[PriceLevel]:
        return sorted(self.asks.values(), key=lambda x: x.price)[:self.depth]

    @property
    def best_bid(self) -> Optional[float]:
        return max(self.bids.keys(), default=None)

    @property
    def best_ask(self) -> Optional[float]:
        return min(self.asks.keys(), default=None)

    @property
    def mid_price(self) -> Optional[float]:
        if self.best_bid and self.best_ask:
            return (self.best_bid + self.best_ask) / 2
        return None


# ─── Module 2: Liquidity Density ─────────────────────────────

class LiquidityDensityCalc:
    @staticmethod
    def compute(book: LiquidityOrderBook) -> float:
        all_levels = book.sorted_bids() + book.sorted_asks()
        if len(all_levels) < 2:
            return 0.0
        total_liq = sum(l.size for l in all_levels)
        prices    = [l.price for l in all_levels]
        price_rng = max(prices) - min(prices)
        return total_liq / price_rng if price_rng > 0 else float("inf")

    @staticmethod
    def classify(ld: float) -> str:
        if ld > 400:  return "THICK"
        if ld > 150:  return "NORMAL"
        if ld > 80:   return "FRAGILE"
        return "VACUUM_PRONE"


# ─── Module 3: Gravity Engine ─────────────────────────────────

class GravityEngine:
    def __init__(self, multiplier: float = CLUSTER_MULTIPLIER):
        self.multiplier = multiplier

    def _gravity_score(self, lvl: PriceLevel, mid: float) -> float:
        dist = max(abs(lvl.price - mid), 0.5)
        cw   = lvl.size * lvl.persistence * (1.0 / dist)
        return cw / (dist ** GRAVITY_DECAY)

    def compute(self, book: LiquidityOrderBook) -> tuple[Optional[GravityTarget], Optional[GravityTarget]]:
        mid = book.mid_price
        if mid is None:
            return None, None
        all_levels = book.sorted_bids() + book.sorted_asks()
        if not all_levels:
            return None, None
        avg_liq   = sum(l.size for l in all_levels) / len(all_levels)
        threshold = avg_liq * self.multiplier
        clusters  = [l for l in all_levels if l.size >= threshold]
        if not clusters:
            return None, None

        scored = sorted([(self._gravity_score(l, mid), l) for l in clusters], key=lambda x: -x[0])
        max_sc  = scored[0][0] if scored else 1.0

        up_target = down_target = None
        for score, lvl in scored:
            direction = Direction.UP if lvl.price > mid else Direction.DOWN
            target    = GravityTarget(
                price=lvl.price,
                strength=round(score / max_sc, 4),
                direction=direction,
                cluster_size=lvl.size
            )
            if direction == Direction.UP   and up_target   is None: up_target   = target
            if direction == Direction.DOWN and down_target is None: down_target = target
            if up_target and down_target:
                break
        return up_target, down_target


# ─── Module 4: Gap Detector ───────────────────────────────────

class GapDetector:
    def __init__(self, threshold: float = GAP_THRESHOLD, width: int = GAP_WIDTH):
        self.threshold = threshold
        self.width     = width

    def detect(self, book: LiquidityOrderBook) -> list[VacuumZone]:
        zones: list[VacuumZone] = []
        for levels, direction in [
            (book.sorted_asks(), Direction.UP),
            (list(reversed(book.sorted_bids())), Direction.DOWN)
        ]:
            run: list[PriceLevel] = []
            for lvl in levels:
                if lvl.size < self.threshold:
                    run.append(lvl)
                else:
                    if len(run) >= self.width:
                        self._flush(run, direction, zones)
                    run = []
            if len(run) >= self.width:
                self._flush(run, direction, zones)
        return zones

    def _flush(self, run: list[PriceLevel], direction: Direction, zones: list):
        prices   = [l.price for l in run]
        deficits = [self.threshold - l.size for l in run]
        zones.append(VacuumZone(
            price_low=min(prices), price_high=max(prices),
            gap_length=len(run),
            avg_deficit=sum(deficits) / len(deficits),
            direction=direction
        ))


# ─── Module 5: Vacuum Score ───────────────────────────────────

class VacuumScoreCalc:
    @staticmethod
    def compute(zone: VacuumZone, ar: float, ld: float) -> float:
        if ld == 0: return 0.0
        return round((zone.avg_deficit * zone.gap_length * ar) / ld, 4)

    @staticmethod
    def classify(vs: float) -> str:
        if vs < 2:  return "NORMAL"
        if vs < 5:  return "MODERATE_VACUUM"
        return "EXPLOSIVE_VACUUM"


# ─── Module 6: Cancellation Tracker ──────────────────────────

class CancellationTracker:
    def __init__(self, window: float = CANCEL_WINDOW_SEC):
        self.window  = window
        self._events: deque[tuple[float, str]] = deque()

    def record(self, event_type: str):
        now = time.time()
        self._events.append((now, event_type))
        self._purge(now)

    def _purge(self, now: float):
        cutoff = now - self.window
        while self._events and self._events[0][0] < cutoff:
            self._events.popleft()

    @property
    def cancel_rate(self) -> float:
        self._purge(time.time())
        added    = sum(1 for _, e in self._events if e == "add")
        canceled = sum(1 for _, e in self._events if e == "cancel")
        return round(canceled / added, 4) if added else 0.0


# ─── Module 7: Aggression Tracker ────────────────────────────

class AggressionTracker:
    def __init__(self, window: int = AGGRESSION_WINDOW):
        self._trades: deque[tuple[float, str]] = deque(maxlen=window)  # (size, side)

    def record(self, size: float, side: str):
        self._trades.append((size, side))

    @property
    def buy_vol(self) -> float:
        return sum(s for s, d in self._trades if d == "buy")

    @property
    def sell_vol(self) -> float:
        return sum(s for s, d in self._trades if d == "sell")

    @property
    def aggression_ratio(self) -> float:
        sv = self.sell_vol
        return round(self.buy_vol / sv, 4) if sv > 0 else (float("inf") if self.buy_vol > 0 else 1.0)

    @property
    def buyer_pct(self) -> float:
        total = self.buy_vol + self.sell_vol
        return round(self.buy_vol / total * 100, 2) if total > 0 else 50.0

    @property
    def direction(self) -> Direction:
        ar = self.aggression_ratio
        if ar > 2:   return Direction.UP
        if ar < 0.5: return Direction.DOWN
        return Direction.NEUTRAL


# ─── Module 8: Consumption Rate ───────────────────────────────

class ConsumptionTracker:
    def __init__(self, window: float = LCR_WINDOW_SEC):
        self.window = window
        self._fills: deque[tuple[float, float]] = deque()

    def record(self, volume: float):
        now = time.time()
        self._fills.append((now, volume))
        self._purge(now)

    def _purge(self, now: float):
        cutoff = now - self.window
        while self._fills and self._fills[0][0] < cutoff:
            self._fills.popleft()

    @property
    def lcr(self) -> float:
        self._purge(time.time())
        return round(sum(v for _, v in self._fills) / self.window, 4)


# ─── Module 9: Force Model ────────────────────────────────────

class ForceModel:
    @staticmethod
    def resolve(
        up_gravity: Optional[GravityTarget],
        down_gravity: Optional[GravityTarget],
        best_vacuum: Optional[tuple[VacuumZone, float]],
        ar: float
    ) -> tuple[Direction, Optional[float], bool, float, float]:
        gf_up   = (up_gravity.strength * up_gravity.cluster_size)     if up_gravity   else 0.0
        gf_down = (down_gravity.strength * down_gravity.cluster_size) if down_gravity else 0.0

        if best_vacuum:
            zone, vs = best_vacuum
            vf = vs * ar
            vac_dir = zone.direction
        else:
            vf = 0.0
            vac_dir = Direction.NEUTRAL

        dominant = up_gravity if gf_up >= gf_down else down_gravity
        gf = max(gf_up, gf_down)
        is_fast = vf > gf

        if is_fast:
            direction = vac_dir
            target = (best_vacuum[0].price_high if vac_dir == Direction.UP
                      else best_vacuum[0].price_low) if best_vacuum else None
        else:
            direction = dominant.direction if dominant else Direction.NEUTRAL
            target    = dominant.price     if dominant else None

        return direction, target, is_fast, gf, vf


# ─── Module 10: Fragility Index ───────────────────────────────

class FragilityCalc:
    @staticmethod
    def compute(ld: float, cr: float, vs: float, ar: float, lcr: float) -> float:
        safe_ld = max(ld, 0.001)
        return round((1.0 / safe_ld) * 3 + cr * 2 + vs * 3 + ar * 2 + lcr * 2, 4)

    @staticmethod
    def classify(fs: float) -> str:
        if fs < 5:  return "STABLE"
        if fs < 10: return "UNSTABLE"
        return "EXPLOSIVE"


# ─── Master Liquidity Engine ─────────────────────────────────

class LiquidityEngine:
    """Orchestrates all 10 modules — called once per signal tick."""

    def __init__(self):
        self.book         = LiquidityOrderBook()
        self.gap_detector = GapDetector()
        self.gravity      = GravityEngine()
        self.cancel       = CancellationTracker()
        self.aggression   = AggressionTracker()
        self.consumption  = ConsumptionTracker()

    def record_trade(self, size: float, side: str):
        self.aggression.record(size, side)
        self.consumption.record(size)

    def record_cancel(self, event_type: str):
        self.cancel.record(event_type)

    def compute(self) -> LiquiditySignal:
        # Module 2
        ld = LiquidityDensityCalc.compute(self.book)

        # Module 3
        up_g, dn_g = self.gravity.compute(self.book)

        # Module 4 + 5
        ar   = self.aggression.aggression_ratio
        best_vacuum: Optional[tuple[VacuumZone, float]] = None
        best_vs = 0.0
        for zone in self.gap_detector.detect(self.book):
            vs = VacuumScoreCalc.compute(zone, ar, ld)
            if vs > best_vs:
                best_vs      = vs
                best_vacuum  = (zone, vs)

        # Module 6/7/8
        cr      = self.cancel.cancel_rate
        lcr     = self.consumption.lcr
        buyer_p = self.aggression.buyer_pct
        agg_dir = self.aggression.direction

        # Module 9
        direction, target, is_fast, gf, vf = ForceModel.resolve(up_g, dn_g, best_vacuum, ar)

        # Module 10
        fs = FragilityCalc.compute(ld, cr, best_vs, ar, lcr)

        active_gravity = (up_g if direction == Direction.UP else dn_g)

        return LiquiditySignal(
            market_state          = FragilityCalc.classify(fs),
            gravity_up            = up_g,
            gravity_down          = dn_g,
            active_gravity        = active_gravity,
            vacuum_zone           = best_vacuum[0] if best_vacuum else None,
            vacuum_score          = best_vs,
            vacuum_classification = VacuumScoreCalc.classify(best_vs),
            fragility_score       = fs,
            fragility_class       = FragilityCalc.classify(fs),
            liq_density           = round(ld, 4),
            liq_density_class     = LiquidityDensityCalc.classify(ld),
            cancel_rate           = cr,
            lcr                   = lcr,
            buyer_pct             = buyer_p,
            aggression_ratio      = ar,
            aggression_direction  = agg_dir,
            expected_target       = target,
            expected_fast         = is_fast,
            gravity_force         = round(gf, 4),
            vacuum_force          = round(vf, 4),
        )


# ═════════════════════════════════════════════════════════════
# SHARED STATE
# ═════════════════════════════════════════════════════════════

state_lock            = threading.Lock()
orderbook_bids:  dict[float, float] = {}
orderbook_asks:  dict[float, float] = {}
price_buffer          = deque(maxlen=PRICE_BUFFER_SIZE)
trade_buffer          = deque(maxlen=TRADE_BUFFER_SIZE)
microprice_history    = deque(maxlen=MICROPRICE_HISTORY_SIZE)
hidden_liquidity_tracker: dict[float, float] = defaultdict(float)
markov_counts: dict   = defaultdict(lambda: {"up": 0, "down": 0, "flat": 0})
prediction_history    = deque(maxlen=500)

cycle_lock_result: dict = {}
last_cycle_update: float = 0.0
cycle_lock            = threading.Lock()

audit_results         = deque(maxlen=200)
audit_lock            = threading.Lock()

feature_history: dict = {
    k: deque(maxlen=FEATURE_WINDOW_SIZE)
    for k in ("drift","imbalance","slope","depletion","vwap_dev","vpin","volatility")
}

_last_forecast_time:  float        = 0.0
_locked_prediction:   Optional[dict] = None
_forecast_lock        = threading.Lock()

latest_result: dict = {}
result_lock    = threading.Lock()

# Single shared liquidity engine instance
liquidity_engine = LiquidityEngine()
liquidity_lock   = threading.Lock()

# ═════════════════════════════════════════════════════════════
# SIGNAL FUNCTIONS
# ═════════════════════════════════════════════════════════════

def orderbook_slope(bids, asks):
    if len(bids) < 5 or len(asks) < 5: return 0.0
    bp = np.array(sorted(bids.keys(), reverse=True)[:5], dtype=np.float64)
    bs = np.array([bids[p] for p in bp], dtype=np.float64)
    ap = np.array(sorted(asks.keys())[:5], dtype=np.float64)
    as_ = np.array([asks[p] for p in ap], dtype=np.float64)
    return float(np.polyfit(bp, bs, 1)[0] - np.polyfit(ap, as_, 1)[0])

def liquidity_gap(bids, asks):
    bl = sorted(bids.keys(), reverse=True)
    al = sorted(asks.keys())
    bg = max((bl[i]-bl[i+1] for i in range(len(bl)-1)), default=0.0)
    ag = max((al[i+1]-al[i] for i in range(len(al)-1)), default=0.0)
    return float(bg), float(ag)

def volatility_regime(prices):
    if len(prices) < 50: return "UNKNOWN", 0.0
    vol = float(np.std(np.diff(np.array(list(prices), dtype=np.float64))))
    if vol > VOLATILITY_HIGH_THRESHOLD:    return "HIGH_VOLATILITY", vol
    elif vol > VOLATILITY_TREND_THRESHOLD: return "TRENDING", vol
    return "RANGE", vol

def compute_vwap(trades):
    if not trades: return None
    arr = np.array([(t[0], t[1]) for t in trades], dtype=np.float64)
    total = np.sum(arr[:, 1])
    return float(np.sum(arr[:, 0] * arr[:, 1]) / total) if total > 0 else None

def vwap_deviation(current_price, vwap):
    if not vwap or vwap == 0: return 0.0
    return (current_price - vwap) / vwap

def hidden_liquidity_persistence(price, qty, bids, asks):
    hidden_liquidity_tracker[price] += qty
    visible = max(bids.get(price, 0.0), asks.get(price, 0.0))
    if visible == 0: return False
    if hidden_liquidity_tracker[price] / visible > HIDDEN_LIQUIDITY_RATIO:
        hidden_liquidity_tracker[price] = 0.0
        return True
    return False

def queue_imbalance(bids, asks):
    bl = sorted(bids.keys(), reverse=True)[:5]
    al = sorted(asks.keys())[:5]
    bid_liq = sum(bids[p] for p in bl)
    ask_liq = sum(asks[p] for p in al)
    total   = bid_liq + ask_liq
    return float((bid_liq - ask_liq) / total) if total > 0 else 0.0

def prob_up_from_qi(qi):
    return (1.0 + max(-1.0, min(1.0, qi))) / 2.0

def compute_microprice(bids, asks):
    if not bids or not asks: return None
    bb = max(bids.keys()); bsz = bids[bb]
    ba = min(asks.keys()); asz = asks[ba]
    total = bsz + asz
    if total == 0: return None
    return float((bb * asz + ba * bsz) / total)

def microprice_drift(micro, bids, asks):
    if not bids or not asks: return 0.0
    return micro - (max(bids.keys()) + min(asks.keys())) / 2.0

def microprice_momentum(history):
    if len(history) < 2: return 0.0
    return float(history[-1] - history[-2])

def microprice_impact(drift, bids, asks, levels=5):
    if not bids or not asks: return 0.0
    bd = sum(bids[p] for p in sorted(bids.keys(), reverse=True)[:levels])
    ad = sum(asks[p] for p in sorted(asks.keys())[:levels])
    avg = (bd + ad) / 2.0
    if avg == 0: return 0.0
    return drift / (min(avg / 500.0, 1.0) + 1e-9)

def professional_forecast(drift, qi, slope, vacuum, history):
    velocity   = microprice_momentum(history)
    vac_signal = 1.0 if vacuum == "UP_VACUUM" else (-1.0 if vacuum == "DOWN_VACUUM" else 0.0)
    total_score = (W1_DRIFT * drift + W2_QI * qi
                   + W3_SLOPE * float(np.sign(slope) if slope else 0)
                   + W4_VACUUM * vac_signal + velocity * 100.0)
    prediction = ("BULLISH" if total_score > MICRO_BULL_THRESH
                  else "BEARISH" if total_score < MICRO_BEAR_THRESH else "NEUTRAL")
    return {
        "prediction": prediction,
        "confidence": round(min(95.0, abs(total_score) * 10.0), 2),
        "raw_score":  round(total_score, 6),
        "drift":      round(drift, 6),
        "velocity":   round(velocity, 6),
    }

def liquidity_vacuum_signal(bids, asks):
    top_bids = sorted(bids.keys(), reverse=True)[:10]
    top_asks = sorted(asks.keys())[:10]
    bid_liq  = sum(bids[p] for p in top_bids)
    ask_liq  = sum(asks[p] for p in top_asks)
    if bid_liq == 0 or ask_liq == 0: return "NONE"
    if bid_liq < ask_liq * LIQUIDITY_VACUUM_RATIO: return "DOWN_VACUUM"
    if ask_liq < bid_liq * LIQUIDITY_VACUUM_RATIO: return "UP_VACUUM"
    return "NONE"

def market_regime(slope, vol_state, imbalance):
    if vol_state == "HIGH_VOLATILITY":
        if imbalance >  IMBALANCE_THRESHOLD: return "STRONG_BULL_TREND"
        if imbalance < -IMBALANCE_THRESHOLD: return "STRONG_BEAR_TREND"
    if vol_state == "TRENDING":
        if slope > 0: return "BULL_TREND"
        if slope < 0: return "BEAR_TREND"
    return "RANGE"

def compute_vpin(trades, window=VPIN_WINDOW):
    recent   = list(trades)[-window:]
    if len(recent) < 10: return 0.0
    buy_vol  = sum(t[1] for t in recent if t[2] == "buy")
    sell_vol = sum(t[1] for t in recent if t[2] == "sell")
    total    = buy_vol + sell_vol
    return abs(buy_vol - sell_vol) / total if total > 0 else 0.0

def bid_ask_bounce(prices, window=20):
    arr  = list(prices)[-window:]
    if len(arr) < 3: return 0.0
    diff  = np.diff(np.array(arr, dtype=np.float64))
    signs = np.sign(diff)
    rev   = int(np.sum(signs[:-1] != signs[1:]))
    return rev / (len(signs) - 1) if len(signs) > 1 else 0.0

def depth_ratio(bids, asks, levels=10):
    bd = sum(bids[p] for p in sorted(bids.keys(), reverse=True)[:levels])
    ad = sum(asks[p] for p in sorted(asks.keys())[:levels])
    return float(bd / ad) if ad > 0 else 1.0

def _discretize_state(spread, qi, slope, vol_regime):
    st = "1T" if spread <= 1.5 else "WIDE"
    qt = "POS" if qi > 0.2 else ("NEG" if qi < -0.2 else "NEU")
    sl = "BID_HEAVY" if slope > 0 else ("ASK_HEAVY" if slope < 0 else "BALANCED")
    return (st, qt, sl, vol_regime[:4])

def update_markov(state, price_change):
    if price_change > 0:   markov_counts[state]["up"]   += 1
    elif price_change < 0: markov_counts[state]["down"] += 1
    else:                  markov_counts[state]["flat"] += 1

def markov_predict(state):
    counts = markov_counts.get(state)
    if not counts: return None
    total = sum(counts.values())
    if total < 10: return None
    pu = counts["up"] / total; pf = counts["flat"] / total; pd = counts["down"] / total
    pred = ("BULLISH" if pu > pf and pu > pd else "BEARISH" if pd > pf and pd > pu else "NEUTRAL")
    return {"prediction": pred, "p_up": round(pu, 4), "p_flat": round(pf, 4),
            "p_down": round(pd, 4), "samples": total, "state": list(state)}

def estimate_poisson_rate(trades, window=POISSON_WINDOW):
    recent = list(trades)[-window:]
    if len(recent) < 5: return 0.0, 0.0
    bt = [t[1] for t in recent if t[2] == "buy"]
    st = [t[1] for t in recent if t[2] == "sell"]
    return float(np.mean(bt)) if bt else 0.0, float(np.mean(st)) if st else 0.0

def queue_depletion_times(bids, asks, trades):
    if not bids or not asks:
        return {"signal": "NEUTRAL", "t_bid": None, "t_ask": None,
                "lambda_buy": 0.0, "lambda_sell": 0.0, "depletion_diff": 0.0}
    bb = max(bids.keys()); q_bid = bids[bb]
    ba = min(asks.keys()); q_ask = asks[ba]
    lb, ls = estimate_poisson_rate(trades)
    t_bid = (q_bid / ls) if ls > 0 else float("inf")
    t_ask = (q_ask / lb) if lb > 0 else float("inf")
    signal = "BULLISH" if t_ask < t_bid else ("BEARISH" if t_bid < t_ask else "NEUTRAL")
    dd = 0.0
    if not math.isinf(t_bid) and not math.isinf(t_ask) and (t_bid + t_ask) > 0:
        dd = (t_bid - t_ask) / (t_bid + t_ask)
    return {"signal": signal,
            "t_bid":  round(t_bid, 4) if not math.isinf(t_bid) else None,
            "t_ask":  round(t_ask, 4) if not math.isinf(t_ask) else None,
            "lambda_buy": round(lb, 6), "lambda_sell": round(ls, 6),
            "depletion_diff": round(dd, 6)}

def queue_consumption_probability(bids, asks):
    if not bids or not asks: return 0.5
    bb = max(bids.keys()); bsz = bids[bb]
    ba = min(asks.keys()); asz = asks[ba]
    total = bsz + asz
    return (1.0 + (bsz - asz) / total) / 2.0 if total > 0 else 0.5

def sigmoid(x):
    return (1.0 / (1.0 + math.exp(-x))) if x >= 0 else (math.exp(x) / (1.0 + math.exp(x)))

def sigmoid_combined_probability(drift, qi, slope, vacuum, depletion_diff):
    vs = 1.0 if vacuum == "UP_VACUUM" else (-1.0 if vacuum == "DOWN_VACUUM" else 0.0)
    logit = (SIG_W1_DRIFT * drift + SIG_W2_QI * qi
             + SIG_W3_SLOPE * float(np.sign(slope) if slope else 0)
             + SIG_W4_VACUUM * vs + SIG_W5_DEPLETION * depletion_diff)
    p_up = sigmoid(logit)
    pred = "BULLISH" if p_up > 0.60 else ("BEARISH" if p_up < 0.40 else "NEUTRAL")
    return {"p_up": round(p_up, 4), "p_down": round(1 - p_up, 4),
            "logit": round(logit, 4), "prediction": pred}

def update_feature_history(features):
    for k in feature_history:
        feature_history[k].append(features[k])

def compute_feature_means():
    return {k: float(np.mean(dq)) if dq else 0.0 for k, dq in feature_history.items()}

def _compute_horizon_prediction(means):
    ss = float(np.sign(means["slope"])) if means["slope"] != 0 else 0.0
    logit = (HZ_W1_DRIFT * means["drift"] + HZ_W2_IMBAL * means["imbalance"]
             + HZ_W3_SLOPE * ss + HZ_W4_DEPLETION * means["depletion"]
             + HZ_W5_VWAP_DEV * means["vwap_dev"] - HZ_W6_VPIN * means["vpin"])
    p_up = sigmoid(logit)
    pred = "BULLISH" if p_up > FORECAST_BULL_THRESH else ("BEARISH" if p_up < FORECAST_BEAR_THRESH else "NEUTRAL")
    return {
        "prediction":       pred,
        "probability_up":   round(p_up, 4),
        "probability_down": round(1.0 - p_up, 4),
        "confidence":       round(abs(p_up - 0.5) * 200, 2),
        "logit":            round(logit, 6),
        "feature_means":    {k: round(v, 6) for k, v in means.items()},
        "samples":          min((len(dq) for dq in feature_history.values()), default=0),
    }

def forecast_engine(features):
    global _last_forecast_time, _locked_prediction
    update_feature_history(features)
    now = time.time()
    with _forecast_lock:
        needs = (_locked_prediction is None or (now - _last_forecast_time) >= FORECAST_INTERVAL)
        if needs:
            _locked_prediction              = _compute_horizon_prediction(compute_feature_means())
            _last_forecast_time             = now
            _locked_prediction["just_updated"]      = True
            _locked_prediction["valid_until"]       = now + FORECAST_INTERVAL
            _locked_prediction["computed_at"]       = datetime.now().strftime("%H:%M:%S")
        else:
            _locked_prediction["just_updated"] = False
        _locked_prediction["seconds_remaining"] = max(0.0, _locked_prediction["valid_until"] - now)
        return dict(_locked_prediction)


# ─────────────────────────────────────────────────────────────
# COMBINED SIGNAL MODEL (includes liquidity engine output)
# ─────────────────────────────────────────────────────────────

def combined_signal_model(bids, asks, trades, prices, mp_hist, liq_signal: LiquiditySignal):
    score  = 0
    detail = {}

    # ── Traditional microstructure signals ──────────────────

    slope   = orderbook_slope(bids, asks)
    slope_c = int(np.sign(slope))
    score  += slope_c
    detail["slope"] = {"value": round(slope, 6), "contribution": slope_c}

    bid_gap, ask_gap = liquidity_gap(bids, asks)
    gap_c  = +2 if ask_gap > bid_gap else (-2 if bid_gap > ask_gap else 0)
    score += gap_c
    detail["liquidity_gap"] = {"bid_gap": round(bid_gap, 4), "ask_gap": round(ask_gap, 4), "contribution": gap_c}

    imbalance = queue_imbalance(bids, asks)
    imb_c     = +2 if imbalance > IMBALANCE_THRESHOLD else (-2 if imbalance < -IMBALANCE_THRESHOLD else 0)
    score    += imb_c
    detail["queue_imbalance"] = {"value": round(imbalance, 4), "p_up": round(prob_up_from_qi(imbalance), 4),
                                  "contribution": imb_c}

    vac_str = liquidity_vacuum_signal(bids, asks)
    vac_c   = +3 if vac_str == "UP_VACUUM" else (-3 if vac_str == "DOWN_VACUUM" else 0)
    score  += vac_c
    detail["liquidity_vacuum_simple"] = {"state": vac_str, "contribution": vac_c}

    vwap  = compute_vwap(trades)
    dev   = vwap_deviation(list(prices)[-1], vwap) if prices and vwap else 0.0
    dev_c = +1 if dev > 0 else (-1 if dev < 0 else 0)
    score += dev_c
    detail["vwap"] = {"vwap": round(vwap, 4) if vwap else None,
                      "deviation_pct": round(dev * 100, 4), "contribution": dev_c}

    dr    = depth_ratio(bids, asks)
    dr_c  = +1 if dr > 1.2 else (-1 if dr < 0.8 else 0)
    score += dr_c
    detail["depth_ratio"] = {"value": round(dr, 4), "contribution": dr_c}

    vpin   = compute_vpin(trades)
    vpin_c = -1 if vpin > 0.6 else 0
    score += vpin_c
    detail["vpin"] = {"value": round(vpin, 4), "contribution": vpin_c}

    bounce   = bid_ask_bounce(prices)
    bounce_c = -1 if bounce > 0.6 else 0
    score   += bounce_c
    detail["bounce"] = {"value": round(bounce, 4), "contribution": bounce_c}

    micro = compute_microprice(bids, asks)
    if micro is not None: mp_hist.append(micro)
    detail["microprice_raw"] = round(micro, 4) if micro else None

    drift   = microprice_drift(micro, bids, asks) if micro else 0.0
    drift_c = +2 if drift > 0 else (-2 if drift < 0 else 0)
    score  += drift_c
    detail["microprice_drift"] = {
        "value": round(drift, 6), "contribution": drift_c,
        "interpretation": ("upward pressure" if drift > 0 else "downward pressure" if drift < 0 else "neutral")
    }

    velocity   = microprice_momentum(mp_hist)
    velocity_c = +2 if velocity > 0 else (-2 if velocity < 0 else 0)
    score     += velocity_c
    detail["microprice_momentum"] = {"velocity": round(velocity, 6), "contribution": velocity_c}
    detail["microprice_impact"]   = round(microprice_impact(drift, bids, asks), 6)

    pro   = professional_forecast(drift, imbalance, slope, vac_str, mp_hist)
    pro_c = +2 if pro["prediction"] == "BULLISH" else (-2 if pro["prediction"] == "BEARISH" else 0)
    score += pro_c
    pro["contribution"] = pro_c
    detail["professional_forecast"] = pro

    vol_state, vol_raw = volatility_regime(prices)
    regime             = market_regime(slope, vol_state, imbalance)
    detail["volatility_regime"] = {"label": vol_state, "raw": round(vol_raw, 6)}
    detail["market_regime"]     = regime

    if bids and asks:
        spread     = min(asks.keys()) - max(bids.keys())
        detail["spread"] = spread
        m_state    = _discretize_state(spread, imbalance, slope, vol_state)
        markov_res = markov_predict(m_state)
        if len(prices) >= 2:
            p_list = list(prices)
            update_markov(m_state, p_list[-1] - p_list[-2])
    else:
        detail["spread"] = None
        markov_res = None

    if markov_res:
        mk_c = +2 if markov_res["prediction"] == "BULLISH" else (-2 if markov_res["prediction"] == "BEARISH" else 0)
        score += mk_c; markov_res["contribution"] = mk_c
    else:
        markov_res = {"prediction": "LEARNING", "p_up": None, "p_flat": None,
                      "p_down": None, "samples": 0, "contribution": 0}
    detail["markov"] = markov_res

    depletion = queue_depletion_times(bids, asks, trades)
    dep_c     = +2 if depletion["signal"] == "BULLISH" else (-2 if depletion["signal"] == "BEARISH" else 0)
    score    += dep_c; depletion["contribution"] = dep_c
    detail["queue_depletion"]        = depletion
    detail["queue_consumption_p_up"] = round(queue_consumption_probability(bids, asks), 4)

    sig_res = sigmoid_combined_probability(drift, imbalance, slope, vac_str, depletion.get("depletion_diff", 0.0))
    sig_c   = +2 if sig_res["prediction"] == "BULLISH" else (-2 if sig_res["prediction"] == "BEARISH" else 0)
    score  += sig_c; sig_res["contribution"] = sig_c
    detail["sigmoid_model"] = sig_res

    tick_features = {
        "drift": drift, "imbalance": imbalance, "slope": slope,
        "depletion": depletion.get("depletion_diff", 0.0),
        "vwap_dev": dev, "vpin": vpin, "volatility": vol_raw,
    }
    horizon = forecast_engine(tick_features)
    detail["horizon_forecast"] = horizon

    # ── NEW: Liquidity Gravity + Vacuum Engine signals ───────

    # Gravity contributes directional signal
    if liq_signal.active_gravity:
        g    = liq_signal.active_gravity
        gc   = +3 if g.direction == Direction.UP else -3
        score += gc
        detail["gravity_engine"] = {
            "direction":    g.direction.value,
            "target_price": g.price,
            "strength":     g.strength,
            "cluster_size": g.cluster_size,
            "contribution": gc,
        }
    else:
        detail["gravity_engine"] = {"direction": "NONE", "contribution": 0}

    # Vacuum contributes directional signal
    if liq_signal.vacuum_zone:
        z    = liq_signal.vacuum_zone
        vc   = +3 if z.direction == Direction.UP else -3
        score += vc
        detail["vacuum_engine"] = {
            "direction":      z.direction.value,
            "zone_low":       z.price_low,
            "zone_high":      z.price_high,
            "gap_length":     z.gap_length,
            "vacuum_score":   liq_signal.vacuum_score,
            "classification": liq_signal.vacuum_classification,
            "contribution":   vc,
        }
    else:
        detail["vacuum_engine"] = {"direction": "NONE", "contribution": 0}

    # Aggression direction from engine
    agg_dir_c = +2 if liq_signal.aggression_direction == Direction.UP else \
                (-2 if liq_signal.aggression_direction == Direction.DOWN else 0)
    score += agg_dir_c
    detail["aggression_engine"] = {
        "buyer_pct":           liq_signal.buyer_pct,
        "aggression_ratio":    liq_signal.aggression_ratio,
        "direction":           liq_signal.aggression_direction.value,
        "cancel_rate":         liq_signal.cancel_rate,
        "lcr":                 liq_signal.lcr,
        "contribution":        agg_dir_c,
    }

    # Full liquidity engine state
    detail["liquidity_engine"] = {
        "market_state":        liq_signal.market_state,
        "fragility_score":     liq_signal.fragility_score,
        "fragility_class":     liq_signal.fragility_class,
        "liquidity_density":   liq_signal.liq_density,
        "density_class":       liq_signal.liq_density_class,
        "gravity_force":       liq_signal.gravity_force,
        "vacuum_force":        liq_signal.vacuum_force,
        "expected_target":     liq_signal.expected_target,
        "expected_fast_move":  liq_signal.expected_fast,
        "gravity_up_target":   liq_signal.gravity_up.price   if liq_signal.gravity_up   else None,
        "gravity_up_strength": liq_signal.gravity_up.strength if liq_signal.gravity_up  else None,
        "gravity_dn_target":   liq_signal.gravity_down.price  if liq_signal.gravity_down else None,
        "gravity_dn_strength": liq_signal.gravity_down.strength if liq_signal.gravity_down else None,
    }

    # Final prediction from score
    if score >= SCORE_BULL_THRESHOLD:
        prediction = "BULLISH"
    elif score <= SCORE_BEAR_THRESHOLD:
        prediction = "BEARISH"
    else:
        prediction = "NEUTRAL"

    confidence = min(100, abs(score) * 10)
    last_price = list(prices)[-1] if prices else None

    # ── MASTER META SIGNAL ENGINE ─────────────────────────────
    # Weights
    w_micro  = 3.0; w_sig   = 2.0; w_markov = 1.5
    w_dep    = 2.0; w_pro   = 2.5; w_hor    = 3.0
    w_grav   = 2.0; w_vac   = 2.0; w_agg    = 1.5

    def norm_s(v):
        if v in ["BULLISH", "UP", "UP_VACUUM"]: return 1
        if v in ["BEARISH", "DOWN", "DOWN_VACUUM"]: return -1
        return 0

    s_micro  = norm_s(prediction) # base prediction from score
    s_sig    = norm_s(sig_res.get("prediction"))
    s_markov = norm_s(markov_res.get("prediction"))
    s_dep    = norm_s(depletion.get("signal"))
    s_pro    = norm_s(pro.get("prediction"))
    s_hor    = norm_s(horizon.get("prediction"))
    s_grav   = norm_s(detail["gravity_engine"].get("direction"))
    s_vac    = norm_s(detail["vacuum_engine"].get("direction"))
    s_agg    = norm_s(detail["aggression_engine"].get("direction"))

    meta_score = (
        s_micro * w_micro + s_sig * w_sig + s_markov * w_markov +
        s_dep * w_dep + s_pro * w_pro + s_hor * w_hor +
        s_grav * w_grav + s_vac * w_vac + s_agg * w_agg
    )

    max_score = w_micro + w_sig + w_markov + w_dep + w_pro + w_hor + w_grav + w_vac + w_agg
    meta_conf = abs(meta_score) / max_score

    if meta_score > 2.0:    final_meta_pred = "BULLISH"
    elif meta_score < -2.0: final_meta_pred = "BEARISH"
    else:                   final_meta_pred = "NEUTRAL"

    # Momentum filter
    vel = detail["microprice_momentum"].get("velocity", 0)
    if vel > 0 and final_meta_pred == "BULLISH": meta_conf += 0.05
    if vel < 0 and final_meta_pred == "BEARISH": meta_conf += 0.05
    meta_conf = min(1.0, meta_conf)

    # Volatility Regime Filter
    if regime == "RANGE":
        meta_conf *= 0.8

    master_signal = {
        "prediction": final_meta_pred,
        "confidence": round(meta_conf * 100, 2),
        "meta_score": round(meta_score, 3),
        "signal_alignment": {
            "microstructure": s_micro,
            "sigmoid":        s_sig,
            "markov":         s_markov,
            "depletion":      s_dep,
            "pro_forecast":   s_pro,
            "horizon":        s_hor,
            "gravity":        s_grav,
            "vacuum":         s_vac,
            "aggression":     s_agg
        }
    }

    return {
        "prediction":    prediction,
        "score":         score,
        "confidence":    confidence,
        "last_price":    last_price,
        "timestamp":     datetime.now().isoformat(),
        "master_signal": master_signal,
        "detail":        detail,
        "micro":         micro,
    }


# ═════════════════════════════════════════════════════════════
# WEBSOCKET FEEDS
# ═════════════════════════════════════════════════════════════

def _on_trade_msg(ws, message):
    try:
        d     = json.loads(message)
        if d.get("e") != "trade": return
        price = float(d["p"]); qty = float(d["q"])
        side  = "sell" if d.get("m") else "buy"
        with state_lock:
            price_buffer.append(price)
            trade_buffer.append((price, qty, side))
            hidden_liquidity_persistence(price, qty, orderbook_bids, orderbook_asks)
        with liquidity_lock:
            liquidity_engine.record_trade(qty, side)
    except Exception as exc:
        logger.error(f"Trade msg error: {exc}")

def _on_book_msg(ws, message):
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
        with liquidity_lock:
            liquidity_engine.book.sync_from_ws(
                dict(orderbook_bids), dict(orderbook_asks)
            )
    except Exception as exc:
        logger.error(f"Book msg error: {exc}")

def _start_ws(url, on_msg):
    while True:
        try:
            ws = websocket.WebSocketApp(
                url,
                on_message=on_msg,
                on_error=lambda w, e: logger.error(f"WS error: {e}"),
                on_close=lambda w, c, m: logger.warning("WS closed. Reconnecting…")
            )
            ws.run_forever(ping_interval=20, ping_timeout=8)
        except Exception as exc:
            logger.error(f"WS fatal: {exc}")
        time.sleep(3)


# ═════════════════════════════════════════════════════════════
# SIGNAL COMPUTATION LOOP
# ═════════════════════════════════════════════════════════════

def signal_loop():
    global last_cycle_update
    while True:
        time.sleep(1)
        with state_lock:
            if not orderbook_bids or not orderbook_asks or len(price_buffer) < 15:
                continue
            bids    = dict(orderbook_bids)
            asks    = dict(orderbook_asks)
            trades  = deque(trade_buffer)
            prices  = deque(price_buffer)
            mp_hist = deque(microprice_history)

        with liquidity_lock:
            liq_signal = liquidity_engine.compute()

        try:
            result = combined_signal_model(bids, asks, trades, prices, mp_hist, liq_signal)
            with state_lock:
                if result.get("micro") is not None:
                    microprice_history.append(result["micro"])

            now = time.time()
            with cycle_lock:
                if not cycle_lock_result or (now - last_cycle_update) >= CYCLE_DURATION:
                    cycle_lock_result.clear()
                    cycle_lock_result.update(result)
                    last_cycle_update = now
                    print(f"  [CYCLE] New 30-min cycle @ {datetime.now().strftime('%H:%M:%S')}")

                current = dict(cycle_lock_result)
                current["last_price"]    = result["last_price"]
                current["next_cycle_in"] = round(CYCLE_DURATION - (now - last_cycle_update))
                current["master_signal"] = result["master_signal"]
                current["detail"]        = result["detail"]

                with result_lock:
                    latest_result.clear()
                    latest_result.update(current)

            if result["confidence"] >= 80:
                with audit_lock:
                    prediction_history.append({
                        "prediction": result["prediction"],
                        "confidence": result["confidence"],
                        "price":      result["last_price"],
                        "time":       now,
                        "checked":    False,
                    })
        except Exception as exc:
            logger.error(f"Signal error: {exc}")


# ═════════════════════════════════════════════════════════════
# PREDICTION AUDIT ENGINE
# ═════════════════════════════════════════════════════════════

def audit_prediction_engine():
    while True:
        time.sleep(10)
        with audit_lock:
            for pred in list(prediction_history):
                if pred["checked"]: continue
                if time.time() - pred["time"] < 1800: continue
                with state_lock:
                    if not price_buffer: continue
                    current_price = list(price_buffer)[-1]
                change_pct = ((current_price - pred["price"]) / pred["price"]) * 100
                if change_pct > 0.1:   mr = "BULLISH_MOVE"
                elif change_pct < -0.1: mr = "BEARISH_MOVE"
                else:                   mr = "SIDEWAYS"
                audit_results.append({
                    "prediction":       pred["prediction"],
                    "confidence":       pred["confidence"],
                    "start_price":      pred["price"],
                    "end_price":        current_price,
                    "price_change_pct": round(change_pct, 4),
                    "market_result":    mr,
                    "prediction_correct": (
                        (pred["prediction"] == "BULLISH" and mr == "BULLISH_MOVE") or
                        (pred["prediction"] == "BEARISH" and mr == "BEARISH_MOVE")
                    ),
                    "prediction_time": datetime.fromtimestamp(pred["time"]).isoformat(),
                    "checked_time":    datetime.now().isoformat(),
                })
                pred["checked"] = True


# ═════════════════════════════════════════════════════════════
# FLASK APP
# ═════════════════════════════════════════════════════════════

app = Flask(__name__)
CORS(app)

DASHBOARD_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Microstructure Signal Engine</title>
<link href="https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@300;400;600;700&family=Syne:wght@400;700;800&display=swap" rel="stylesheet">
<style>
  :root {
    --bg:       #04070f;
    --panel:    #080d1a;
    --border:   #0f1e3a;
    --bull:     #00e5a0;
    --bear:     #ff3a5c;
    --neutral:  #7a8caa;
    --accent:   #2979ff;
    --gold:     #ffb74d;
    --text:     #c8d8f0;
    --dim:      #3a4a66;
    --font-mono: 'JetBrains Mono', monospace;
    --font-disp: 'Syne', sans-serif;
  }
  * { margin:0; padding:0; box-sizing:border-box; }
  body { background:var(--bg); color:var(--text); font-family:var(--font-mono); font-size:13px; min-height:100vh; }

  /* Scanline overlay */
  body::before {
    content:''; position:fixed; inset:0; z-index:0; pointer-events:none;
    background: repeating-linear-gradient(0deg, transparent, transparent 2px, rgba(0,0,0,.18) 2px, rgba(0,0,0,.18) 4px);
  }

  .root { position:relative; z-index:1; padding:20px; max-width:1600px; margin:0 auto; }

  /* Header */
  header { display:flex; align-items:center; justify-content:space-between; border-bottom:1px solid var(--border); padding-bottom:16px; margin-bottom:24px; }
  .logo { font-family:var(--font-disp); font-size:22px; font-weight:800; letter-spacing:.04em;
          background:linear-gradient(90deg,#2979ff,#00e5a0); -webkit-background-clip:text; -webkit-text-fill-color:transparent; }
  .symbol-tag { background:var(--border); border:1px solid var(--accent); border-radius:4px; padding:4px 12px;
                font-size:11px; letter-spacing:.12em; color:var(--accent); }
  .clock { font-size:11px; color:var(--dim); letter-spacing:.06em; }

  /* Grid */
  .grid { display:grid; grid-template-columns:repeat(4,1fr); gap:14px; }
  .grid-3 { display:grid; grid-template-columns:repeat(3,1fr); gap:14px; margin-top:14px; }
  .grid-2 { display:grid; grid-template-columns:repeat(2,1fr); gap:14px; margin-top:14px; }
  .span2 { grid-column:span 2; }

  /* Panel */
  .panel {
    background:var(--panel); border:1px solid var(--border); border-radius:8px; padding:16px;
    position:relative; overflow:hidden; transition:border-color .3s;
  }
  .panel::before {
    content:''; position:absolute; top:0; left:0; right:0; height:2px;
    background:linear-gradient(90deg,var(--accent),transparent);
  }
  .panel.bull::before { background:linear-gradient(90deg,var(--bull),transparent); }
  .panel.bear::before { background:linear-gradient(90deg,var(--bear),transparent); }
  .panel.gold::before { background:linear-gradient(90deg,var(--gold),transparent); }

  .panel-title { font-family:var(--font-disp); font-size:9px; letter-spacing:.16em; color:var(--dim);
                 text-transform:uppercase; margin-bottom:10px; }

  /* Big prediction display */
  .pred-main { font-family:var(--font-disp); font-size:48px; font-weight:800; line-height:1; letter-spacing:-.01em; }
  .pred-main.BULLISH { color:var(--bull); text-shadow:0 0 40px rgba(0,229,160,.4); }
  .pred-main.BEARISH { color:var(--bear); text-shadow:0 0 40px rgba(255,58,92,.4); }
  .pred-main.NEUTRAL { color:var(--neutral); }

  .score-badge { display:inline-block; margin-top:6px; font-size:11px; letter-spacing:.08em;
                 padding:2px 8px; border-radius:3px; }
  .score-badge.bull { background:rgba(0,229,160,.12); color:var(--bull); border:1px solid rgba(0,229,160,.3); }
  .score-badge.bear { background:rgba(255,58,92,.12); color:var(--bear); border:1px solid rgba(255,58,92,.3); }
  .score-badge.neu  { background:rgba(122,140,170,.12); color:var(--neutral); border:1px solid rgba(122,140,170,.3); }

  /* Confidence bar */
  .conf-wrap { margin-top:10px; }
  .conf-label { display:flex; justify-content:space-between; font-size:10px; color:var(--dim); margin-bottom:4px; }
  .conf-bar { height:4px; background:var(--border); border-radius:2px; overflow:hidden; }
  .conf-fill { height:100%; border-radius:2px; transition:width .6s ease; }
  .conf-fill.bull { background:linear-gradient(90deg,#00b37a,var(--bull)); }
  .conf-fill.bear { background:linear-gradient(90deg,#b32040,var(--bear)); }
  .conf-fill.neu  { background:var(--neutral); }

  /* Metric rows */
  .metric { display:flex; justify-content:space-between; align-items:center;
            padding:5px 0; border-bottom:1px solid var(--border); }
  .metric:last-child { border-bottom:none; }
  .metric-label { color:var(--dim); font-size:11px; }
  .metric-value { font-size:12px; font-weight:600; }
  .metric-value.bull { color:var(--bull); }
  .metric-value.bear { color:var(--bear); }
  .metric-value.gold { color:var(--gold); }
  .metric-value.acc  { color:var(--accent); }

  /* Gauge */
  .gauge-wrap { display:flex; justify-content:center; padding:8px 0; }
  svg.gauge { overflow:visible; }

  /* Force meter */
  .force-bar-wrap { margin-top:8px; }
  .force-row { display:flex; align-items:center; gap:8px; margin:4px 0; font-size:11px; }
  .force-label { width:72px; color:var(--dim); }
  .force-track { flex:1; height:6px; background:var(--border); border-radius:3px; overflow:hidden; }
  .force-fill-g { height:100%; background:linear-gradient(90deg,var(--accent),#82b1ff); border-radius:3px; transition:width .5s; }
  .force-fill-v { height:100%; background:linear-gradient(90deg,var(--gold),#ffe0b2); border-radius:3px; transition:width .5s; }
  .force-num { width:48px; text-align:right; color:var(--text); font-size:10px; }

  /* Gravity targets */
  .target-row { display:flex; justify-content:space-between; margin:6px 0; align-items:center; }
  .target-price { font-size:15px; font-weight:700; }
  .target-price.up   { color:var(--bull); }
  .target-price.down { color:var(--bear); }
  .target-str  { font-size:10px; color:var(--dim); }
  .strength-pip { display:inline-block; width:8px; height:8px; border-radius:50%; margin-right:4px; }

  /* Vacuum zone */
  .vacuum-zone { background:rgba(255,183,77,.06); border:1px solid rgba(255,183,77,.2);
                 border-radius:5px; padding:8px 10px; margin-top:6px; font-size:11px; }
  .vacuum-zone .label { color:var(--gold); font-size:10px; letter-spacing:.1em; margin-bottom:4px; }

  /* Tag chips */
  .chip { display:inline-block; padding:2px 7px; border-radius:3px; font-size:10px; margin:2px; letter-spacing:.06em; }
  .chip.STABLE    { background:rgba(0,229,160,.1); color:var(--bull); border:1px solid rgba(0,229,160,.25); }
  .chip.UNSTABLE  { background:rgba(255,183,77,.1); color:var(--gold); border:1px solid rgba(255,183,77,.25); }
  .chip.EXPLOSIVE { background:rgba(255,58,92,.15); color:var(--bear); border:1px solid rgba(255,58,92,.3); }
  .chip.THICK     { background:rgba(41,121,255,.1); color:var(--accent); border:1px solid rgba(41,121,255,.25); }
  .chip.NORMAL    { background:rgba(122,140,170,.1); color:var(--neutral); border:1px solid rgba(122,140,170,.2); }
  .chip.FRAGILE   { background:rgba(255,183,77,.1); color:var(--gold); border:1px solid rgba(255,183,77,.2); }
  .chip.VACUUM_PRONE { background:rgba(255,58,92,.1); color:var(--bear); border:1px solid rgba(255,58,92,.2); }

  /* Price large */
  .price-large { font-family:var(--font-disp); font-size:32px; font-weight:700; letter-spacing:.02em; color:#fff; }

  /* Cycle timer */
  .cycle-bar { height:3px; background:var(--border); border-radius:2px; margin-top:6px; overflow:hidden; }
  .cycle-fill { height:100%; background:linear-gradient(90deg,var(--accent),var(--bull)); border-radius:2px; transition:width 1s linear; }

  /* Status dot */
  .dot { display:inline-block; width:7px; height:7px; border-radius:50%; margin-right:5px; }
  .dot.live   { background:var(--bull); box-shadow:0 0 6px var(--bull); animation:pulse 1.5s infinite; }
  .dot.load   { background:var(--gold); }
  @keyframes pulse { 0%,100%{opacity:1}50%{opacity:.4} }

  /* Section heading */
  .sec-head { font-family:var(--font-disp); font-size:10px; letter-spacing:.18em; color:var(--dim);
              text-transform:uppercase; margin:18px 0 10px; display:flex; align-items:center; gap:8px; }
  .sec-head::after { content:''; flex:1; height:1px; background:var(--border); }

  /* Loading */
  #loading { position:fixed; inset:0; background:var(--bg); z-index:999; display:flex;
             flex-direction:column; align-items:center; justify-content:center; gap:12px; }
  .load-logo { font-family:var(--font-disp); font-size:28px; font-weight:800;
               background:linear-gradient(90deg,#2979ff,#00e5a0); -webkit-background-clip:text; -webkit-text-fill-color:transparent; }
  .load-bar  { width:200px; height:2px; background:var(--border); border-radius:1px; overflow:hidden; }
  .load-prog { height:100%; width:30%; background:var(--accent); border-radius:1px; animation:loadprog 1s infinite; }
  @keyframes loadprog { 0%{transform:translateX(-100%)}100%{transform:translateX(400%)} }
</style>
</head>
<body>
<div id="loading">
  <div class="load-logo">MICROSTRUCTURE ENGINE</div>
  <div style="font-size:11px;color:var(--dim);letter-spacing:.1em">CONNECTING TO MARKET FEED…</div>
  <div class="load-bar"><div class="load-prog"></div></div>
</div>

<div class="root" id="main" style="display:none">

<header>
  <div class="logo">MICROSTRUCTURE ENGINE v3</div>
  <div style="display:flex;gap:12px;align-items:center;">
    <span class="symbol-tag" id="sym">BTCUSDT</span>
    <span id="status-dot"><span class="dot load"></span><span id="status-txt" style="font-size:11px;color:var(--dim)">CONNECTING</span></span>
  </div>
  <div class="clock" id="clock">--:--:--</div>
</header>

<!-- Row 1 -->
<div class="grid">

  <!-- Prediction -->
  <div class="panel" id="pred-panel">
    <div class="panel-title">30-Min Prediction</div>
    <div class="pred-main NEUTRAL" id="pred-text">—</div>
    <div><span class="score-badge neu" id="score-badge">SCORE 0</span></div>
    <div class="conf-wrap">
      <div class="conf-label"><span>Confidence</span><span id="conf-pct">0%</span></div>
      <div class="conf-bar"><div class="conf-fill neu" id="conf-bar" style="width:0%"></div></div>
    </div>
    <div style="margin-top:8px;font-size:10px;color:var(--dim)">Next cycle: <span id="cycle-secs" style="color:var(--text)">—</span>s</div>
    <div class="cycle-bar"><div class="cycle-fill" id="cycle-fill" style="width:0%"></div></div>
  </div>

  <!-- Price -->
  <div class="panel">
    <div class="panel-title">Live Price</div>
    <div class="price-large" id="live-price">—</div>
    <div style="margin-top:8px;">
      <div class="metric"><span class="metric-label">VWAP</span><span class="metric-value acc" id="vwap-val">—</span></div>
      <div class="metric"><span class="metric-label">VWAP Dev</span><span class="metric-value" id="vwap-dev">—</span></div>
      <div class="metric"><span class="metric-label">Spread</span><span class="metric-value" id="spread-val">—</span></div>
      <div class="metric"><span class="metric-label">Mid Price</span><span class="metric-value acc" id="mid-price">—</span></div>
    </div>
  </div>

  <!-- Liquidity Engine State -->
  <div class="panel gold" id="liq-panel">
    <div class="panel-title">Liquidity Engine</div>
    <div id="mkt-state-chip"></div>
    <div id="density-chip" style="margin-top:4px;"></div>
    <div style="margin-top:10px;">
      <div class="metric"><span class="metric-label">Fragility</span><span class="metric-value gold" id="frag-score">—</span></div>
      <div class="metric"><span class="metric-label">LCR</span><span class="metric-value" id="lcr-val">— c/s</span></div>
      <div class="metric"><span class="metric-label">Cancel Rate</span><span class="metric-value" id="cancel-rate">—</span></div>
      <div class="metric"><span class="metric-label">Liq Density</span><span class="metric-value acc" id="ld-val">—</span></div>
    </div>
  </div>

  <!-- Aggression -->
  <div class="panel" id="agg-panel">
    <div class="panel-title">Order Aggression</div>
    <div style="display:flex;align-items:center;gap:12px;margin-bottom:10px;">
      <div style="font-family:var(--font-disp);font-size:36px;font-weight:800;" id="buyer-pct-txt">—</div>
      <div style="font-size:11px;color:var(--dim)">BUYERS</div>
    </div>
    <div class="metric"><span class="metric-label">AR</span><span class="metric-value" id="ar-val">—</span></div>
    <div class="metric"><span class="metric-label">VPIN</span><span class="metric-value" id="vpin-val">—</span></div>
    <div class="metric"><span class="metric-label">Direction</span><span class="metric-value" id="agg-dir">—</span></div>
    <div class="metric"><span class="metric-label">Depth Ratio</span><span class="metric-value" id="depth-ratio">—</span></div>
  </div>
</div>

<!-- Row 2 -->
<div class="grid-3">

  <!-- Gravity Engine -->
  <div class="panel">
    <div class="panel-title">Gravity Engine — Liquidity Magnets</div>
    <div id="grav-up-wrap" style="margin-bottom:8px;">
      <div style="font-size:10px;color:var(--dim);letter-spacing:.1em;margin-bottom:4px;">▲ UPWARD TARGET</div>
      <div class="target-row">
        <div class="target-price up" id="grav-up-price">—</div>
        <div class="target-str">STR <span id="grav-up-str">—</span></div>
      </div>
    </div>
    <div id="grav-dn-wrap">
      <div style="font-size:10px;color:var(--dim);letter-spacing:.1em;margin-bottom:4px;">▼ DOWNWARD TARGET</div>
      <div class="target-row">
        <div class="target-price down" id="grav-dn-price">—</div>
        <div class="target-str">STR <span id="grav-dn-str">—</span></div>
      </div>
    </div>
    <div class="force-bar-wrap">
      <div class="force-row"><span class="force-label">Gravity</span><div class="force-track"><div class="force-fill-g" id="gf-bar" style="width:0%"></div></div><span class="force-num" id="gf-num">0</span></div>
      <div class="force-row"><span class="force-label">Vacuum</span><div class="force-track"><div class="force-fill-v" id="vf-bar" style="width:0%"></div></div><span class="force-num" id="vf-num">0</span></div>
    </div>
    <div style="margin-top:8px;font-size:11px;" id="expected-move-txt"></div>
  </div>

  <!-- Vacuum Engine -->
  <div class="panel">
    <div class="panel-title">Vacuum Engine — Gap Zones</div>
    <div id="vacuum-content">
      <div style="color:var(--dim);font-size:11px;">No vacuum zones detected</div>
    </div>
    <div style="margin-top:12px;">
      <div class="metric"><span class="metric-label">Queue Imbalance</span><span class="metric-value" id="qi-val">—</span></div>
      <div class="metric"><span class="metric-label">Slope</span><span class="metric-value" id="slope-val">—</span></div>
      <div class="metric"><span class="metric-label">Vol Regime</span><span class="metric-value acc" id="vol-reg">—</span></div>
      <div class="metric"><span class="metric-label">Market Regime</span><span class="metric-value" id="mkt-reg">—</span></div>
    </div>
  </div>

  <!-- Horizon Forecast -->
  <div class="panel bull" id="hor-panel">
    <div class="panel-title">30-Min Horizon Forecast</div>
    <div class="pred-main NEUTRAL" id="hor-pred" style="font-size:32px;">—</div>
    <div class="metric" style="margin-top:8px;"><span class="metric-label">P(Up)</span><span class="metric-value bull" id="hor-pup">—</span></div>
    <div class="metric"><span class="metric-label">P(Down)</span><span class="metric-value bear" id="hor-pdn">—</span></div>
    <div class="metric"><span class="metric-label">Confidence</span><span class="metric-value gold" id="hor-conf">—</span></div>
    <div class="metric"><span class="metric-label">Samples</span><span class="metric-value" id="hor-samples">—</span></div>
    <div class="metric"><span class="metric-label">Valid for</span><span class="metric-value acc" id="hor-valid">—</span></div>
  </div>

</div>

<!-- Row 3 -->
<div class="grid-2">

  <!-- Depletion & Sigmoid -->
  <div class="panel">
    <div class="panel-title">Queue Depletion + Sigmoid Model</div>
    <div class="metric"><span class="metric-label">Depletion Signal</span><span class="metric-value" id="dep-sig">—</span></div>
    <div class="metric"><span class="metric-label">T-Bid (s)</span><span class="metric-value" id="tbid">—</span></div>
    <div class="metric"><span class="metric-label">T-Ask (s)</span><span class="metric-value" id="task">—</span></div>
    <div class="metric"><span class="metric-label">λ-Buy</span><span class="metric-value acc" id="lbuy">—</span></div>
    <div class="metric"><span class="metric-label">λ-Sell</span><span class="metric-value bear" id="lsell">—</span></div>
    <div style="border-top:1px solid var(--border);margin-top:8px;padding-top:8px;">
      <div class="metric"><span class="metric-label">Sigmoid P(Up)</span><span class="metric-value bull" id="sig-pup">—</span></div>
      <div class="metric"><span class="metric-label">Sigmoid P(Down)</span><span class="metric-value bear" id="sig-pdn">—</span></div>
      <div class="metric"><span class="metric-label">Sigmoid Pred</span><span class="metric-value" id="sig-pred">—</span></div>
    </div>
  </div>

  <!-- Markov + Microprice -->
  <div class="panel">
    <div class="panel-title">Markov Chain + Microprice</div>
    <div class="metric"><span class="metric-label">Markov Pred</span><span class="metric-value" id="mk-pred">—</span></div>
    <div class="metric"><span class="metric-label">P(Up)</span><span class="metric-value bull" id="mk-pup">—</span></div>
    <div class="metric"><span class="metric-label">P(Down)</span><span class="metric-value bear" id="mk-pdn">—</span></div>
    <div class="metric"><span class="metric-label">Samples</span><span class="metric-value" id="mk-samples">—</span></div>
    <div style="border-top:1px solid var(--border);margin-top:8px;padding-top:8px;">
      <div class="metric"><span class="metric-label">Microprice</span><span class="metric-value acc" id="mp-val">—</span></div>
      <div class="metric"><span class="metric-label">Drift</span><span class="metric-value" id="mp-drift">—</span></div>
      <div class="metric"><span class="metric-label">Momentum</span><span class="metric-value" id="mp-mom">—</span></div>
      <div class="metric"><span class="metric-label">Impact</span><span class="metric-value gold" id="mp-impact">—</span></div>
    </div>
  </div>

</div>

<!-- Footer -->
<div style="margin-top:20px;border-top:1px solid var(--border);padding-top:12px;display:flex;justify-content:space-between;font-size:10px;color:var(--dim);">
  <span>Microstructure Signal Engine v3.0 · Liquidity Vacuum + Gravity · 10-Module Engine</span>
  <span id="ts-footer">—</span>
</div>

</div><!-- /root -->

<script>
const $ = id => document.getElementById(id);
let prevPred = '';

function colClass(pred) {
  return pred === 'BULLISH' ? 'bull' : pred === 'BEARISH' ? 'bear' : 'neu';
}
function dirColor(dir) {
  return dir === 'UP' ? 'var(--bull)' : dir === 'DOWN' ? 'var(--bear)' : 'var(--neutral)';
}
function fmt(n, dec=2) { return n != null ? (+n).toFixed(dec) : '—'; }

function renderChip(id, text, cls) {
  $(id).innerHTML = `<span class="chip ${cls}">${text}</span>`;
}

async function poll() {
  try {
    const r = await fetch('/api/signals');
    const j = await r.json();
    if (j.status !== 'ok') return;
    const d = j.data;

    $('loading').style.display = 'none';
    $('main').style.display = 'block';

    const det = d.detail || {};
    const liq = det.liquidity_engine || {};
    const grav = det.gravity_engine || {};
    const vac  = det.vacuum_engine  || {};
    const agg  = det.aggression_engine || {};
    const dep  = det.queue_depletion || {};
    const sig  = det.sigmoid_model   || {};
    const mk   = det.markov || {};
    const mp   = det.microprice_drift || {};
    const hor  = det.horizon_forecast || {};
    const qi   = det.queue_imbalance  || {};
    const sl   = det.slope || {};
    const vr   = det.volatility_regime || {};
    const mr   = det.market_regime || 'RANGE';
    const pro  = det.professional_forecast || {};
    const vwap = det.vwap || {};
    const dr   = det.depth_ratio || {};
    const vpin = det.vpin || {};
    const vacs = det.liquidity_vacuum_simple || {};

    // Header
    const status = $('status-dot');
    status.innerHTML = `<span class="dot live"></span><span style="font-size:11px;color:var(--bull);letter-spacing:.06em">LIVE</span>`;

    // Prediction
    const pred = d.prediction || 'NEUTRAL';
    const cc   = colClass(pred);
    const pPanel = $('pred-panel');
    pPanel.className = 'panel ' + cc;
    $('pred-text').className = 'pred-main ' + pred;
    $('pred-text').textContent = pred;
    const badge = $('score-badge');
    badge.className = 'score-badge ' + cc;
    badge.textContent = `SCORE ${d.score >= 0 ? '+' : ''}${d.score}`;
    $('conf-pct').textContent = (d.confidence || 0) + '%';
    const bar = $('conf-bar');
    bar.className = 'conf-fill ' + cc;
    bar.style.width = (d.confidence || 0) + '%';

    const cyc = d.next_cycle_in || 0;
    $('cycle-secs').textContent = cyc;
    $('cycle-fill').style.width = Math.max(0, (1 - cyc / 1800) * 100) + '%';

    // Price
    if (d.last_price) {
      $('live-price').textContent = '$' + (+d.last_price).toLocaleString('en-US', {minimumFractionDigits:2, maximumFractionDigits:2});
    }
    $('vwap-val').textContent   = vwap.vwap ? '$' + fmt(vwap.vwap, 2) : '—';
    $('vwap-dev').textContent   = vwap.deviation_pct != null ? fmt(vwap.deviation_pct, 4) + '%' : '—';
    $('spread-val').textContent = det.spread != null ? fmt(det.spread, 2) : '—';
    $('mid-price').textContent  = liq.expected_target ? '$' + fmt(liq.expected_target, 2) : '—';

    // Liquidity engine
    renderChip('mkt-state-chip', liq.market_state || '—', liq.market_state || 'STABLE');
    renderChip('density-chip',   liq.density_class || '—', liq.density_class || 'NORMAL');
    $('frag-score').textContent  = fmt(liq.fragility_score, 2);
    $('lcr-val').textContent     = agg.lcr != null ? fmt(agg.lcr, 1) + ' c/s' : '—';
    $('cancel-rate').textContent = agg.cancel_rate != null ? fmt(agg.cancel_rate * 100, 1) + '%' : '—';
    $('ld-val').textContent      = fmt(liq.liquidity_density, 1);

    // Aggression
    const bp = agg.buyer_pct || 50;
    const bpEl = $('buyer-pct-txt');
    bpEl.textContent = fmt(bp, 1) + '%';
    bpEl.style.color = bp > 55 ? 'var(--bull)' : bp < 45 ? 'var(--bear)' : 'var(--neutral)';
    $('ar-val').textContent     = fmt(agg.aggression_ratio, 3);
    $('vpin-val').textContent   = fmt(vpin.value, 4);
    $('agg-dir').textContent    = agg.direction || '—';
    $('agg-dir').style.color    = dirColor(agg.direction);
    $('depth-ratio').textContent = fmt(dr.value, 3);

    // Gravity
    $('grav-up-price').textContent = liq.gravity_up_target ? '$' + fmt(liq.gravity_up_target, 2) : '—';
    $('grav-up-str').textContent   = fmt(liq.gravity_up_strength, 4);
    $('grav-dn-price').textContent = liq.gravity_dn_target ? '$' + fmt(liq.gravity_dn_target, 2) : '—';
    $('grav-dn-str').textContent   = fmt(liq.gravity_dn_strength, 4);

    const maxF = Math.max(liq.gravity_force || 0, liq.vacuum_force || 0, 1);
    $('gf-bar').style.width  = Math.min(100, ((liq.gravity_force || 0) / maxF) * 100) + '%';
    $('vf-bar').style.width  = Math.min(100, ((liq.vacuum_force  || 0) / maxF) * 100) + '%';
    $('gf-num').textContent  = fmt(liq.gravity_force, 1);
    $('vf-num').textContent  = fmt(liq.vacuum_force, 1);

    if (liq.expected_target) {
      const fm = liq.expected_fast_move;
      $('expected-move-txt').innerHTML =
        `<span style="color:${fm ? 'var(--gold)' : 'var(--accent)'}">
          ${fm ? '⚡ FAST MOVE' : '🔄 GRAVITY PULL'} → $${fmt(liq.expected_target,2)}
        </span>`;
    }

    // Vacuum
    if (vac.direction && vac.direction !== 'NONE') {
      $('vacuum-content').innerHTML = `
        <div class="vacuum-zone">
          <div class="label">▶ ${vac.direction} VACUUM</div>
          <div style="display:flex;justify-content:space-between;">
            <span>Zone: $${fmt(vac.zone_low,2)} – $${fmt(vac.zone_high,2)}</span>
            <span style="color:var(--gold)">${vac.gap_length} levels</span>
          </div>
          <div style="margin-top:4px;">Score: <span style="color:var(--bear)">${fmt(vac.vacuum_score,2)}</span>
            &nbsp;<span class="chip UNSTABLE">${vac.classification||''}</span></div>
        </div>`;
    } else {
      $('vacuum-content').innerHTML = '<div style="color:var(--dim);font-size:11px;">No vacuum zones detected</div>';
    }

    $('qi-val').textContent  = fmt(qi.value, 4);
    $('qi-val').style.color  = qi.value > 0 ? 'var(--bull)' : 'var(--bear)';
    $('slope-val').textContent = fmt(sl.value, 6);
    $('vol-reg').textContent   = vr.label || '—';
    $('mkt-reg').textContent   = mr;

    // Horizon
    const hpred = hor.prediction || 'NEUTRAL';
    const hEl   = $('hor-pred');
    hEl.className    = 'pred-main ' + hpred;
    hEl.textContent  = hpred;
    $('hor-panel').className = 'panel ' + colClass(hpred);
    $('hor-pup').textContent  = hor.probability_up != null ? (hor.probability_up * 100).toFixed(1) + '%' : '—';
    $('hor-pdn').textContent  = hor.probability_down != null ? (hor.probability_down * 100).toFixed(1) + '%' : '—';
    $('hor-conf').textContent = fmt(hor.confidence, 1) + '%';
    $('hor-samples').textContent = hor.samples || '—';
    $('hor-valid').textContent   = hor.seconds_remaining != null ? Math.round(hor.seconds_remaining) + 's' : '—';

    // Depletion
    const depSig = dep.signal || 'NEUTRAL';
    $('dep-sig').textContent  = depSig;
    $('dep-sig').style.color  = depSig === 'BULLISH' ? 'var(--bull)' : depSig === 'BEARISH' ? 'var(--bear)' : 'var(--neutral)';
    $('tbid').textContent   = dep.t_bid != null ? fmt(dep.t_bid, 3) + 's' : '∞';
    $('task').textContent   = dep.t_ask != null ? fmt(dep.t_ask, 3) + 's' : '∞';
    $('lbuy').textContent   = fmt(dep.lambda_buy, 4);
    $('lsell').textContent  = fmt(dep.lambda_sell, 4);
    $('sig-pup').textContent  = sig.p_up  != null ? (sig.p_up * 100).toFixed(1) + '%' : '—';
    $('sig-pdn').textContent  = sig.p_down != null ? (sig.p_down * 100).toFixed(1) + '%' : '—';
    $('sig-pred').textContent = sig.prediction || '—';
    $('sig-pred').style.color = dirColor(sig.prediction === 'BULLISH' ? 'UP' : sig.prediction === 'BEARISH' ? 'DOWN' : 'NEUTRAL');

    // Markov
    $('mk-pred').textContent = mk.prediction || 'LEARNING';
    $('mk-pred').style.color = mk.prediction === 'BULLISH' ? 'var(--bull)' : mk.prediction === 'BEARISH' ? 'var(--bear)' : 'var(--neutral)';
    $('mk-pup').textContent  = mk.p_up  != null ? (mk.p_up * 100).toFixed(1) + '%' : '—';
    $('mk-pdn').textContent  = mk.p_down != null ? (mk.p_down * 100).toFixed(1) + '%' : '—';
    $('mk-samples').textContent = mk.samples || '—';

    // Microprice
    $('mp-val').textContent    = det.microprice_raw != null ? '$' + fmt(det.microprice_raw, 2) : '—';
    $('mp-drift').textContent  = fmt(mp.value, 6);
    $('mp-drift').style.color  = mp.value > 0 ? 'var(--bull)' : 'var(--bear)';
    $('mp-mom').textContent    = fmt(det.microprice_momentum?.velocity, 6);
    $('mp-impact').textContent = fmt(det.microprice_impact, 4);

    // Footer
    $('ts-footer').textContent = d.timestamp ? new Date(d.timestamp).toLocaleTimeString() : '—';

  } catch(e) {
    console.error(e);
  }
}

// Clock
setInterval(() => { $('clock').textContent = new Date().toLocaleTimeString('en-GB'); }, 1000);

// Poll every second
poll();
setInterval(poll, 1000);
</script>
</body>
</html>"""


@app.route("/")
def index():
    return render_template_string(DASHBOARD_HTML)

@app.route("/prediction")
def prediction():
    return send_from_directory(os.getcwd(), "prediction.html")

@app.route("/api/signals")
def get_signals():
    with result_lock:
        if not latest_result:
            return jsonify({"status": "loading", "message": "Waiting for market data…"})
        return jsonify({"status": "ok", "data": dict(latest_result)})

@app.route("/api/status")
def get_status():
    with state_lock:
        return jsonify({
            "price_buffer_size":     len(price_buffer),
            "trade_buffer_size":     len(trade_buffer),
            "orderbook_bids_count":  len(orderbook_bids),
            "orderbook_asks_count":  len(orderbook_asks),
            "feature_history_depth": len(feature_history["drift"]),
            "ready": len(price_buffer) >= 15 and bool(orderbook_bids),
        })

@app.route("/api/audit")
def get_audit():
    with audit_lock:
        results = list(audit_results)
        correct = sum(1 for r in results if r.get("prediction_correct"))
        return jsonify({
            "total_reports":  len(results),
            "correct":        correct,
            "accuracy_pct":   round(correct / len(results) * 100, 2) if results else 0,
            "reports":        results,
        })

@app.route("/api/liquidity")
def get_liquidity():
    """Dedicated endpoint for raw liquidity engine state."""
    with liquidity_lock:
        sig = liquidity_engine.compute()
    return jsonify({
        "market_state":     sig.market_state,
        "fragility_score":  sig.fragility_score,
        "fragility_class":  sig.fragility_class,
        "liq_density":      sig.liq_density,
        "density_class":    sig.liq_density_class,
        "cancel_rate":      sig.cancel_rate,
        "lcr":              sig.lcr,
        "buyer_pct":        sig.buyer_pct,
        "aggression_ratio": sig.aggression_ratio,
        "vacuum_score":     sig.vacuum_score,
        "vacuum_class":     sig.vacuum_classification,
        "gravity_force":    sig.gravity_force,
        "vacuum_force":     sig.vacuum_force,
        "expected_target":  sig.expected_target,
        "expected_fast":    sig.expected_fast,
        "gravity_up":       {"price": sig.gravity_up.price, "strength": sig.gravity_up.strength, "cluster_size": sig.gravity_up.cluster_size} if sig.gravity_up else None,
        "gravity_dn":       {"price": sig.gravity_down.price, "strength": sig.gravity_down.strength, "cluster_size": sig.gravity_down.cluster_size} if sig.gravity_down else None,
        "vacuum_zone":      {"low": sig.vacuum_zone.price_low, "high": sig.vacuum_zone.price_high, "gap_length": sig.vacuum_zone.gap_length, "direction": sig.vacuum_zone.direction.value} if sig.vacuum_zone else None,
    })


# ═════════════════════════════════════════════════════════════
# ENTRY POINT
# ═════════════════════════════════════════════════════════════

if __name__ == "__main__":
    print("\n" + "="*60)
    print("  MICROSTRUCTURE SIGNAL ENGINE v3.0")
    print("  Liquidity Vacuum + Gravity | 10-Module Engine")
    print(f"  Symbol: {SYMBOL.upper()}  |  Cycle: {FORECAST_INTERVAL//60}-min lock")
    print("="*60 + "\n")

    threading.Thread(target=_start_ws, args=(BINANCE_WS_TRADE, _on_trade_msg),
                     name="WS-Trade", daemon=True).start()
    threading.Thread(target=_start_ws, args=(BINANCE_WS_BOOK, _on_book_msg),
                     name="WS-Book", daemon=True).start()

    time.sleep(2)

    threading.Thread(target=signal_loop,             name="Signal-Loop",   daemon=True).start()
    threading.Thread(target=audit_prediction_engine, name="Audit-Engine",  daemon=True).start()

    print("  ✓ WebSocket feeds started")
    print("  ✓ Signal loop running")
    print("  ✓ Audit engine running")
    print(f"\n  Dashboard: http://localhost:5000")
    print(f"  Liquidity API: http://localhost:5000/api/liquidity")
    print(f"  Audit API:     http://localhost:5000/api/audit\n")

    app.run(host="0.0.0.0", port=5000, debug=False, use_reloader=False)