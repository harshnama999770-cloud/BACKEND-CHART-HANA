"""
Professional Market Data Engine  –  v2
========================================
Original systems (v1):
  1.  Raw Exchange Feed Layer
  2.  Low-Latency Data Engine (lock-free ring buffer, sequence reconstruction)
  3.  Market State Reconstruction (incremental order-book)
  4.  Tick Aggregation Engine (footprint / delta)
  5.  Market Microstructure Analytics (imbalance, sweep, iceberg, absorption)
  6.  Volume Distribution Engine (volume profile, POC, value area)
  7.  DOM Analytics Engine (DOM imbalance, liquidity walls, spoof detection)
  8.  Broadcast / WebSocket Layer (FastAPI, throttled push)
  9.  Replay Engine
  10. Latency Optimisations

New systems added in v2:
  11. Liquidity Flow Tracker       – ΔBid / ΔAsk per update cycle
  12. Order Book Pressure Model    – distance-weighted bid/ask pressure score
  13. Liquidity Vacuum Detector    – thin price levels ahead of current price
  14. Volume-Weighted Delta Momentum – time-decayed cumulative delta
  15. Cluster POC Tracker          – POC migration direction across closed candles
  16. Real-Time Feature Vector Engine – numerical state vector for downstream models
"""

from __future__ import annotations

import asyncio
import collections
import json
import math
import threading
import time
from dataclasses import dataclass, field
from typing import Deque, Dict, List, Optional, Tuple

import websocket
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
import uvicorn


# ═══════════════════════════════════════════════════════════════════════════════
# Configuration
# ═══════════════════════════════════════════════════════════════════════════════

SYMBOLS = ["btcusdt", "ethusdt", "solusdt", "bnbusdt", "xrpusdt"]
STREAMS = "/".join([f"{s}@trade/{s}@depth@100ms" for s in SYMBOLS])
BINANCE_WS_URL = f"wss://stream.binance.com:9443/stream?streams={STREAMS}"

TICK_SIZE: float = 0.5           # Price granularity for footprint buckets
CANDLE_INTERVAL: int = 60        # Seconds per candle
MAX_TICKS: int = 2_000           # Ring-buffer depth for raw ticks
MAX_CANDLES: int = 300           # Retained closed candles
BROADCAST_HZ: float = 10.0        # Max broadcasts per second (100 ms throttle)

# Microstructure thresholds
IMBALANCE_THRESHOLD: float = 3.0         # askVol / bidVol ratio
SWEEP_LEVEL_COUNT: int = 3               # Min price levels consumed for sweep
ABSORPTION_VOL_THRESHOLD: float = 5.0   # BTC traded without meaningful move
ABSORPTION_RANGE_THRESHOLD: float = 2.0  # Max price range (USD) during absorption
ICEBERG_MIN_REPEAT: int = 3              # Executions at same price to flag iceberg
DOM_WALL_MULTIPLIER: float = 4.0         # Order size multiple to mark liquidity wall
SPOOF_MAX_LIFE_SEC: float = 2.0          # Orders removed within this window → spoof

# Value area
VALUE_AREA_PCT: float = 0.70

# ── New in v2 ──────────────────────────────────────────────────────────────────
PRESSURE_DEPTH: int = 20                 # Levels used for order-book pressure model
PRESSURE_DECAY: float = 0.9             # Weight multiplier per level away from BBO
VACUUM_LEVELS: int = 10                  # Levels checked for liquidity vacuum
VACUUM_THRESHOLD: float = 5.0           # Cumulative size below this → vacuum
DELTA_MOMENTUM_WINDOW: int = 30         # Candles used in delta momentum calculation
DELTA_TIME_DECAY: float = 0.85          # Per-candle time-weight decay factor
FEATURE_VECTOR_HISTORY: int = 500       # Feature vectors retained in ring buffer


# ═══════════════════════════════════════════════════════════════════════════════
# 1.  Raw tick / order-book message types
# ═══════════════════════════════════════════════════════════════════════════════

@dataclass
class TradeTick:
    timestamp: float
    price: float
    size: float
    is_buyer_maker: bool          # True → seller is aggressor (bid hit)


@dataclass
class OrderBookLevel:
    side: str                     # "bid" | "ask"
    price: float
    size: float
    action: str                   # "update" | "delete"


# ═══════════════════════════════════════════════════════════════════════════════
# 2.  Low-Latency Data Engine
# ═══════════════════════════════════════════════════════════════════════════════

class RingBuffer(collections.deque):
    """Fixed-capacity deque acting as a lock-free ring buffer."""

    def __init__(self, maxlen: int):
        super().__init__(maxlen=maxlen)

    def push(self, item) -> None:
        self.append(item)   # O(1); auto-evicts oldest when full


class SequenceTracker:
    """Detects gaps in sequenced exchange feeds."""

    def __init__(self):
        self._expected: Optional[int] = None

    def validate(self, seq: int) -> bool:
        if self._expected is None:
            self._expected = seq + 1
            return True
        if seq != self._expected:
            self._expected = seq + 1  # re-sync; production would request snapshot
            return False
        self._expected += 1
        return True


class DataEngine:
    """Packet decoding, validation, timestamp normalisation."""

    def __init__(self):
        self.tick_buffer: RingBuffer = RingBuffer(MAX_TICKS)
        self.seq_tracker = SequenceTracker()

    def ingest_trade(self, raw: dict) -> Optional[TradeTick]:
        try:
            # Handle both raw stream and combined stream formats
            data = raw.get("data", raw)
            tick = TradeTick(
                timestamp=data.get("T", time.time() * 1000) / 1000.0,
                price=float(data["p"]),
                size=float(data["q"]),
                is_buyer_maker=bool(data["m"]),
            )
            self.tick_buffer.push(tick)
            return tick
        except (KeyError, ValueError, TypeError):
            return None

    def ingest_order_book(self, raw: dict) -> List[OrderBookLevel]:
        """Binance depth stream sends lists of bids and asks."""
        levels = []
        try:
            data = raw.get("data", raw)
            update_id = data.get("u", 0)
            for b in data.get("b", []):
                levels.append(OrderBookLevel("bid", float(b[0]), float(b[1]), "update", update_id))
            for a in data.get("a", []):
                levels.append(OrderBookLevel("ask", float(a[0]), float(a[1]), "update", update_id))
        except (KeyError, ValueError, TypeError):
            pass
        return levels


# ═══════════════════════════════════════════════════════════════════════════════
# 3.  Market State Reconstruction
# ═══════════════════════════════════════════════════════════════════════════════

class OrderBook:
    """Maintains the full price ladder from incremental updates."""

    def __init__(self):
        self.bids: Dict[float, float] = {}   # price → size
        self.asks: Dict[float, float] = {}
        self.last_update_id: int = 0

    def apply(self, level: OrderBookLevel) -> None:
        if level.update_id < self.last_update_id:
            return
        self.last_update_id = level.update_id
        
        book = self.bids if level.side == "bid" else self.asks
        if level.action == "delete" or level.size == 0:
            book.pop(level.price, None)
        else:
            book[level.price] = level.size

    def best_bid(self) -> Optional[float]:
        return max(self.bids.keys()) if self.bids else None

    def best_ask(self) -> Optional[float]:
        return min(self.asks.keys()) if self.asks else None

    def spread(self) -> Optional[float]:
        bb, ba = self.best_bid(), self.best_ask()
        return (ba - bb) if bb and ba else None

    def snapshot(self, depth: int = 10) -> dict:
        bids = sorted(self.bids.items(), reverse=True)[:depth]
        asks = sorted(self.asks.items())[:depth]
        return {"bids": bids, "asks": asks}

    def cumulative_liquidity(self, side: str, levels: int) -> float:
        """Sum of size across the nearest N levels on the given side."""
        if side == "bid":
            items = sorted(self.bids.items(), reverse=True)[:levels]
        else:
            items = sorted(self.asks.items())[:levels]
        return sum(s for _, s in items)


# ═══════════════════════════════════════════════════════════════════════════════
# 4.  Tick Aggregation Engine
# ═══════════════════════════════════════════════════════════════════════════════

def normalize_price(price: float) -> float:
    return round(round(price / TICK_SIZE) * TICK_SIZE, 2)


@dataclass
class FootprintCluster:
    bid_volume: float = 0.0
    ask_volume: float = 0.0

    @property
    def delta(self) -> float:
        return self.ask_volume - self.bid_volume

    @property
    def imbalance_ratio(self) -> Optional[float]:
        if self.bid_volume == 0:
            return None
        return self.ask_volume / self.bid_volume


@dataclass
class Candle:
    start_time: int
    open: float
    high: float
    low: float
    close: float
    footprint: Dict[float, FootprintCluster] = field(default_factory=dict)

    def update(self, price: float, size: float, is_buyer_maker: bool) -> None:
        self.high = max(self.high, price)
        self.low = min(self.low, price)
        self.close = price
        gp = normalize_price(price)
        cluster = self.footprint.setdefault(gp, FootprintCluster())
        if is_buyer_maker:
            cluster.bid_volume += size
        else:
            cluster.ask_volume += size

    def total_delta(self) -> float:
        return sum(c.delta for c in self.footprint.values())

    def total_volume(self) -> float:
        return sum(c.bid_volume + c.ask_volume for c in self.footprint.values())

    def poc(self) -> Optional[float]:
        """Price level with the highest combined volume in this candle."""
        if not self.footprint:
            return None
        return max(
            self.footprint,
            key=lambda p: self.footprint[p].bid_volume + self.footprint[p].ask_volume,
        )

    def to_wire(self, msg_type: str) -> dict:
        return {
            "type": msg_type,
            "start_time": self.start_time,
            "open": self.open,
            "high": self.high,
            "low": self.low,
            "close": self.close,
            "delta": self.total_delta(),
            "volume": self.total_volume(),
            "poc": self.poc(),
            "footprint": {
                str(p): {"bid": c.bid_volume, "ask": c.ask_volume, "delta": c.delta}
                for p, c in sorted(self.footprint.items())
            },
        }


# ═══════════════════════════════════════════════════════════════════════════════
# 5.  Market Microstructure Analytics Engine
# ═══════════════════════════════════════════════════════════════════════════════

class MicrostructureEngine:
    """Stateful analytics that fire signals from the tick & candle stream."""

    def __init__(self):
        self._price_executions: Dict[float, List[float]] = collections.defaultdict(list)
        self._absorption_window: Deque[TradeTick] = collections.deque(maxlen=200)
        self._recent_prices: Deque[float] = collections.deque(maxlen=50)

    def analyse(self, tick: TradeTick, candle: Candle) -> List[dict]:
        signals: List[dict] = []
        gp = normalize_price(tick.price)
        cluster = candle.footprint.get(gp)

        # Bid-Ask Imbalance
        if cluster and cluster.bid_volume > 0:
            ratio = cluster.ask_volume / cluster.bid_volume
            if ratio >= IMBALANCE_THRESHOLD:
                signals.append({"signal": "BUY_IMBALANCE", "price": gp, "ratio": round(ratio, 2)})
            elif ratio <= 1.0 / IMBALANCE_THRESHOLD:
                signals.append({"signal": "SELL_IMBALANCE", "price": gp, "ratio": round(ratio, 2)})

        # Sweep Detection
        self._recent_prices.append(tick.price)
        if len(self._recent_prices) >= SWEEP_LEVEL_COUNT:
            prices = list(self._recent_prices)[-SWEEP_LEVEL_COUNT:]
            unique_levels = len({normalize_price(p) for p in prices})
            if unique_levels >= SWEEP_LEVEL_COUNT:
                direction = "UP" if prices[-1] > prices[0] else "DOWN"
                signals.append({"signal": f"SWEEP_{direction}", "levels": unique_levels, "price": tick.price})

        # Iceberg Detection
        self._price_executions[gp].append(tick.size)
        execs = self._price_executions[gp]
        if len(execs) >= ICEBERG_MIN_REPEAT:
            self._price_executions[gp] = execs[-ICEBERG_MIN_REPEAT * 2:]
            signals.append({"signal": "ICEBERG", "price": gp, "repeat_count": len(execs)})

        # Absorption Detection
        self._absorption_window.append(tick)
        if len(self._absorption_window) == self._absorption_window.maxlen:
            window = list(self._absorption_window)
            total_vol = sum(t.size for t in window)
            price_range = max(t.price for t in window) - min(t.price for t in window)
            if total_vol >= ABSORPTION_VOL_THRESHOLD and price_range <= ABSORPTION_RANGE_THRESHOLD:
                side = "BID_ABSORPTION" if tick.is_buyer_maker else "ASK_ABSORPTION"
                signals.append({"signal": side, "volume": round(total_vol, 4), "range": round(price_range, 2)})

        return signals


# ═══════════════════════════════════════════════════════════════════════════════
# 6.  Volume Distribution Engine
# ═══════════════════════════════════════════════════════════════════════════════

class VolumeProfileEngine:
    """Session-level volume profile, POC, and value area."""

    def __init__(self):
        self._profile: Dict[float, float] = collections.defaultdict(float)

    def update(self, price: float, size: float) -> None:
        self._profile[normalize_price(price)] += size

    def poc(self) -> Optional[float]:
        if not self._profile:
            return None
        return max(self._profile, key=self._profile.__getitem__)

    def value_area(self) -> dict:
        if not self._profile:
            return {}
        total = sum(self._profile.values())
        target = total * VALUE_AREA_PCT
        sorted_levels = sorted(self._profile.items(), key=lambda x: -x[1])
        accumulated = 0.0
        va_prices: List[float] = []
        for p, v in sorted_levels:
            accumulated += v
            va_prices.append(p)
            if accumulated >= target:
                break
        return {
            "poc": self.poc(),
            "vah": max(va_prices),
            "val": min(va_prices),
            "covered_pct": round(accumulated / total * 100, 1),
        }

    def snapshot(self) -> dict:
        va = self.value_area()
        return {**va, "profile": dict(sorted(self._profile.items()))}


# ═══════════════════════════════════════════════════════════════════════════════
# 7.  DOM Analytics Engine
# ═══════════════════════════════════════════════════════════════════════════════

class DOMAnalyticsEngine:
    """DOM imbalance, liquidity walls, spoof detection."""

    def __init__(self, order_book: OrderBook):
        self._ob = order_book
        self._large_orders: Dict[float, Tuple[float, float]] = {}  # price → (size, ts)
        self._avg_size_window: Deque[float] = collections.deque(maxlen=500)

    def update_avg(self, size: float) -> None:
        self._avg_size_window.append(size)

    def _avg_size(self) -> float:
        if not self._avg_size_window:
            return 1.0
        return sum(self._avg_size_window) / len(self._avg_size_window)

    def analyse(self) -> dict:
        bids = self._ob.bids
        asks = self._ob.asks
        signals: List[dict] = []

        total_bid = sum(bids.values())
        total_ask = sum(asks.values())
        dom_ratio = (total_bid / total_ask) if total_ask else math.inf
        signals.append({"metric": "DOM_RATIO", "value": round(dom_ratio, 3)})

        avg = self._avg_size()
        threshold = avg * DOM_WALL_MULTIPLIER
        for price, size in {**bids, **asks}.items():
            if size >= threshold:
                side = "bid" if price in bids else "ask"
                signals.append({"metric": "LIQUIDITY_WALL", "side": side, "price": price, "size": size})

        now = time.time()
        all_levels = {**bids, **asks}
        for price, size in all_levels.items():
            if size >= threshold and price not in self._large_orders:
                self._large_orders[price] = (size, now)

        for price in list(self._large_orders.keys()):
            orig_size, seen_at = self._large_orders[price]
            current_size = all_levels.get(price, 0)
            if current_size < orig_size * 0.5:
                elapsed = now - seen_at
                if elapsed <= SPOOF_MAX_LIFE_SEC:
                    signals.append({
                        "metric": "SPOOF_DETECTED",
                        "price": price,
                        "orig_size": orig_size,
                        "elapsed_ms": round(elapsed * 1000),
                    })
                del self._large_orders[price]

        return {
            "dom_signals": signals,
            "best_bid": self._ob.best_bid(),
            "best_ask": self._ob.best_ask(),
            "total_bid_liquidity": round(total_bid, 4),
            "total_ask_liquidity": round(total_ask, 4),
        }


# ═══════════════════════════════════════════════════════════════════════════════
# 11.  Liquidity Flow Tracker  (NEW)
# ═══════════════════════════════════════════════════════════════════════════════

class LiquidityFlowTracker:
    """
    Tracks changes in aggregate bid and ask liquidity between successive
    order-book snapshots.

        ΔBidLiquidity = currentTotalBid − previousTotalBid
        ΔAskLiquidity = currentTotalAsk − previousTotalAsk

    Positive ΔBid  → support building.
    Negative ΔBid  → bid liquidity collapsing (potential breakdown).
    """

    def __init__(self, order_book: OrderBook):
        self._ob = order_book
        self._prev_bid: float = 0.0
        self._prev_ask: float = 0.0
        # Rolling history: (timestamp, delta_bid, delta_ask)
        self._history: Deque[Tuple[float, float, float]] = collections.deque(maxlen=500)

    def update(self) -> dict:
        cur_bid = sum(self._ob.bids.values())
        cur_ask = sum(self._ob.asks.values())

        delta_bid = cur_bid - self._prev_bid
        delta_ask = cur_ask - self._prev_ask

        self._prev_bid = cur_bid
        self._prev_ask = cur_ask

        self._history.append((time.time(), delta_bid, delta_ask))

        # Classify the flow event
        if delta_bid > 0 and delta_ask <= 0:
            event = "SUPPORT_BUILDING"
        elif delta_bid < 0 and delta_ask > 0:
            event = "LIQUIDITY_COLLAPSE"
        elif delta_bid > 0 and delta_ask > 0:
            event = "BOTH_SIDES_ADDING"
        elif delta_bid < 0 and delta_ask < 0:
            event = "BOTH_SIDES_REMOVING"
        else:
            event = "NEUTRAL"

        return {
            "delta_bid": round(delta_bid, 4),
            "delta_ask": round(delta_ask, 4),
            "total_bid": round(cur_bid, 4),
            "total_ask": round(cur_ask, 4),
            "event": event,
        }

    def recent_net_flow(self, n: int = 10) -> float:
        """Net bid flow (ΔBid − ΔAsk) over the last n updates."""
        window = list(self._history)[-n:]
        return round(sum(db - da for _, db, da in window), 4)


# ═══════════════════════════════════════════════════════════════════════════════
# 12.  Order Book Pressure Model  (NEW)
# ═══════════════════════════════════════════════════════════════════════════════

class OrderBookPressureModel:
    """
    Computes a signed pressure score by weighting each order-book level
    by its distance from the best price.  Levels closer to the spread
    receive higher weight.

        pressure = Σ(bidSize_i × weight_i) − Σ(askSize_i × weight_i)
        weight_i = PRESSURE_DECAY ^ (i-1)   where i=1 is the best level

    Positive pressure → net buying pressure.
    Negative pressure → net selling pressure.
    """

    def __init__(
        self,
        order_book: OrderBook,
        depth: int = PRESSURE_DEPTH,
        decay: float = PRESSURE_DECAY,
    ):
        self._ob = order_book
        self._depth = depth
        self._decay = decay
        self._history: Deque[float] = collections.deque(maxlen=200)

    def compute(self) -> dict:
        sorted_bids = sorted(self._ob.bids.items(), reverse=True)[: self._depth]
        sorted_asks = sorted(self._ob.asks.items())[: self._depth]

        bid_pressure = sum(size * (self._decay ** i) for i, (_, size) in enumerate(sorted_bids))
        ask_pressure = sum(size * (self._decay ** i) for i, (_, size) in enumerate(sorted_asks))
        net_pressure = bid_pressure - ask_pressure

        self._history.append(net_pressure)

        avg = sum(self._history) / len(self._history) if self._history else 0.0
        momentum = net_pressure - avg

        if net_pressure > 0:
            label = "BUYING_PRESSURE"
        elif net_pressure < 0:
            label = "SELLING_PRESSURE"
        else:
            label = "NEUTRAL"

        return {
            "bid_pressure": round(bid_pressure, 4),
            "ask_pressure": round(ask_pressure, 4),
            "net_pressure": round(net_pressure, 4),
            "pressure_momentum": round(momentum, 4),
            "label": label,
        }


# ═══════════════════════════════════════════════════════════════════════════════
# 13.  Liquidity Vacuum Detector  (NEW)
# ═══════════════════════════════════════════════════════════════════════════════

class LiquidityVacuumDetector:
    """
    Identifies thin price regions above (ask side) or below (bid side) the
    current best price.  A vacuum suggests price may travel quickly through
    that region once entered.

        if cumulative_liquidity(next VACUUM_LEVELS levels) < VACUUM_THRESHOLD
            liquidity_vacuum = True
    """

    def __init__(self, order_book: OrderBook):
        self._ob = order_book

    def detect(self) -> dict:
        bid_cum = self._ob.cumulative_liquidity("bid", VACUUM_LEVELS)
        ask_cum = self._ob.cumulative_liquidity("ask", VACUUM_LEVELS)

        bid_vacuum = bid_cum < VACUUM_THRESHOLD
        ask_vacuum = ask_cum < VACUUM_THRESHOLD

        ask_vacuum_top: Optional[float] = None
        if ask_vacuum and self._ob.asks:
            ask_levels = sorted(self._ob.asks.items())[:VACUUM_LEVELS]
            if ask_levels:
                ask_vacuum_top = ask_levels[-1][0]

        bid_vacuum_bottom: Optional[float] = None
        if bid_vacuum and self._ob.bids:
            bid_levels = sorted(self._ob.bids.items(), reverse=True)[:VACUUM_LEVELS]
            if bid_levels:
                bid_vacuum_bottom = bid_levels[-1][0]

        return {
            "bid_vacuum": bid_vacuum,
            "ask_vacuum": ask_vacuum,
            "bid_cumulative_liquidity": round(bid_cum, 4),
            "ask_cumulative_liquidity": round(ask_cum, 4),
            "ask_vacuum_zone_top": ask_vacuum_top,
            "bid_vacuum_zone_bottom": bid_vacuum_bottom,
        }


# ═══════════════════════════════════════════════════════════════════════════════
# 14.  Volume-Weighted Delta Momentum  (NEW)
# ═══════════════════════════════════════════════════════════════════════════════

class DeltaMomentumEngine:
    """
    Computes time-decayed cumulative delta across recent closed candles.

        deltaMomentum = Σ( delta_i × timeWeight_i )
        timeWeight_i  = DELTA_TIME_DECAY ^ (N - i)   (most recent → weight = 1)

    Rising positive momentum confirms bullish pressure.
    Falling / negative momentum signals bearish regime.
    """

    def __init__(self):
        self._candle_deltas: Deque[Tuple[int, float]] = collections.deque(
            maxlen=DELTA_MOMENTUM_WINDOW
        )

    def record_closed_candle(self, candle: Candle) -> None:
        self._candle_deltas.append((candle.start_time, candle.total_delta()))

    def compute(self) -> dict:
        entries = list(self._candle_deltas)
        n = len(entries)
        if n == 0:
            return {"delta_momentum": 0.0, "candles_used": 0, "trend": "INSUFFICIENT_DATA"}

        momentum = 0.0
        for i, (_, delta) in enumerate(entries):
            weight = DELTA_TIME_DECAY ** (n - 1 - i)  # oldest → lowest weight
            momentum += delta * weight

        trend = "NEUTRAL"
        if n >= 2:
            recent_delta = entries[-1][1]
            prior_delta  = entries[-2][1]
            if momentum > 0 and recent_delta >= prior_delta:
                trend = "BULLISH_ACCELERATING"
            elif momentum > 0 and recent_delta < prior_delta:
                trend = "BULLISH_DECELERATING"
            elif momentum < 0 and recent_delta <= prior_delta:
                trend = "BEARISH_ACCELERATING"
            elif momentum < 0 and recent_delta > prior_delta:
                trend = "BEARISH_DECELERATING"

        return {
            "delta_momentum": round(momentum, 6),
            "candles_used": n,
            "trend": trend,
        }


# ═══════════════════════════════════════════════════════════════════════════════
# 15.  Cluster POC Tracker  (NEW)
# ═══════════════════════════════════════════════════════════════════════════════

class ClusterPOCTracker:
    """
    Records the POC (highest-volume price) for each closed candle and detects
    directional migration of value across the candle series.

        POC_current > POC_previous → value_shift_up   (bulls in control)
        POC_current < POC_previous → value_shift_down (bears in control)
    """

    def __init__(self):
        self._poc_history: Deque[Tuple[int, float]] = collections.deque(maxlen=MAX_CANDLES)
        self._up_streak: int = 0
        self._down_streak: int = 0

    def record(self, candle: Candle) -> dict:
        poc = candle.poc()
        if poc is None:
            return {"poc_shift": "NO_DATA"}

        self._poc_history.append((candle.start_time, poc))

        if len(self._poc_history) < 2:
            return {"poc": poc, "poc_shift": "FIRST_CANDLE"}

        prev_poc = self._poc_history[-2][1]
        cur_poc  = self._poc_history[-1][1]

        if cur_poc > prev_poc:
            shift = "UP"
            self._up_streak += 1
            self._down_streak = 0
        elif cur_poc < prev_poc:
            shift = "DOWN"
            self._down_streak += 1
            self._up_streak = 0
        else:
            shift = "UNCHANGED"

        migration = "NONE"
        if self._up_streak >= 3:
            migration = "SUSTAINED_VALUE_MIGRATION_UP"
        elif self._down_streak >= 3:
            migration = "SUSTAINED_VALUE_MIGRATION_DOWN"

        return {
            "poc": cur_poc,
            "prev_poc": prev_poc,
            "poc_shift": shift,
            "up_streak": self._up_streak,
            "down_streak": self._down_streak,
            "migration": migration,
        }

    def latest(self) -> Optional[float]:
        return self._poc_history[-1][1] if self._poc_history else None

    def history(self, n: int = 20) -> List[dict]:
        items = list(self._poc_history)[-n:]
        return [{"start_time": ts, "poc": poc} for ts, poc in items]


# ═══════════════════════════════════════════════════════════════════════════════
# 16.  Real-Time Feature Vector Engine  (NEW)
# ═══════════════════════════════════════════════════════════════════════════════

@dataclass
class FeatureVector:
    """
    Numerical state representation of the market at a point in time.
    Designed to feed downstream ML models, signal engines, or dashboards.

    Vector layout (index → feature):
        0  delta              – signed volume delta of current candle
        1  dom_imbalance      – bid_pressure / ask_pressure ratio
        2  liquidity_flow     – net ΔBid − ΔAsk over last N updates
        3  price_velocity     – price change per second over last 10 ticks
        4  order_pressure     – weighted net order pressure score
        5  ask_vacuum         – 1.0 if ask-side vacuum detected, else 0.0
        6  bid_vacuum         – 1.0 if bid-side vacuum detected, else 0.0
        7  delta_momentum     – time-weighted delta momentum across candles
        8  poc_shift          – +1 up, −1 down, 0 unchanged
        9  spread             – current bid-ask spread (USD)
    """

    timestamp: float
    delta: float
    dom_imbalance: float
    liquidity_flow: float
    price_velocity: float
    order_pressure: float
    ask_vacuum: float
    bid_vacuum: float
    delta_momentum: float
    poc_shift: float
    spread: float

    def to_list(self) -> List[float]:
        return [
            self.delta,
            self.dom_imbalance,
            self.liquidity_flow,
            self.price_velocity,
            self.order_pressure,
            self.ask_vacuum,
            self.bid_vacuum,
            self.delta_momentum,
            self.poc_shift,
            self.spread,
        ]

    def to_dict(self) -> dict:
        return {
            "timestamp": self.timestamp,
            "vector": self.to_list(),
            "labels": [
                "delta", "dom_imbalance", "liquidity_flow",
                "price_velocity", "order_pressure",
                "ask_vacuum", "bid_vacuum",
                "delta_momentum", "poc_shift", "spread",
            ],
        }


class FeatureVectorEngine:
    """Assembles a FeatureVector from all engine outputs on every update cycle."""

    def __init__(self):
        self._price_history: Deque[Tuple[float, float]] = collections.deque(maxlen=50)
        self._vectors: RingBuffer = RingBuffer(FEATURE_VECTOR_HISTORY)

    def record_price(self, price: float, ts: float) -> None:
        self._price_history.append((ts, price))

    def _price_velocity(self) -> float:
        """Δprice / Δtime over last 10 price observations (USD/s)."""
        if len(self._price_history) < 2:
            return 0.0
        window = list(self._price_history)[-10:]
        t0, p0 = window[0]
        t1, p1 = window[-1]
        dt = t1 - t0
        return (p1 - p0) / dt if dt > 0 else 0.0

    def build(
        self,
        candle: Candle,
        dom_result: dict,
        liquidity_flow_result: dict,
        pressure_result: dict,
        vacuum_result: dict,
        delta_momentum_result: dict,
        poc_result: dict,
        spread: Optional[float],
    ) -> FeatureVector:

        bid_p = pressure_result.get("bid_pressure", 1.0)
        ask_p = pressure_result.get("ask_pressure", 1.0)
        dom_imbalance = (bid_p / ask_p) if ask_p != 0 else 0.0

        shift_map = {
            "UP": 1.0, "DOWN": -1.0, "UNCHANGED": 0.0,
            "FIRST_CANDLE": 0.0, "NO_DATA": 0.0, "LIVE": 0.0,
        }
        poc_shift_val = shift_map.get(poc_result.get("poc_shift", ""), 0.0)

        fv = FeatureVector(
            timestamp=time.time(),
            delta=round(candle.total_delta(), 6),
            dom_imbalance=round(dom_imbalance, 6),
            liquidity_flow=round(
                liquidity_flow_result.get("delta_bid", 0.0)
                - liquidity_flow_result.get("delta_ask", 0.0),
                6,
            ),
            price_velocity=round(self._price_velocity(), 6),
            order_pressure=round(pressure_result.get("net_pressure", 0.0), 6),
            ask_vacuum=1.0 if vacuum_result.get("ask_vacuum") else 0.0,
            bid_vacuum=1.0 if vacuum_result.get("bid_vacuum") else 0.0,
            delta_momentum=round(delta_momentum_result.get("delta_momentum", 0.0), 6),
            poc_shift=poc_shift_val,
            spread=round(spread, 4) if spread is not None else 0.0,
        )

        self._vectors.push(fv)
        return fv

    def recent_vectors(self, n: int = 20) -> List[dict]:
        return [fv.to_dict() for fv in list(self._vectors)[-n:]]


# ═══════════════════════════════════════════════════════════════════════════════
# 8.  Candle Manager
# ═══════════════════════════════════════════════════════════════════════════════

class CandleManager:
    def __init__(self):
        self.current: Optional[Candle] = None
        self.closed: Deque[Candle] = collections.deque(maxlen=MAX_CANDLES)

    def _candle_start(self) -> int:
        return int(time.time() // CANDLE_INTERVAL) * CANDLE_INTERVAL

    def process_tick(self, tick: TradeTick) -> Optional[Candle]:
        """Returns the just-closed Candle when a new interval begins, else None."""
        slot = self._candle_start()

        if self.current is None:
            self.current = Candle(
                start_time=slot,
                open=tick.price,
                high=tick.price,
                low=tick.price,
                close=tick.price,
            )
            return None

        if slot > self.current.start_time:
            closed = self.current
            self.closed.append(closed)
            self.current = Candle(
                start_time=slot,
                open=tick.price,
                high=tick.price,
                low=tick.price,
                close=tick.price,
            )
            return closed

        self.current.update(tick.price, tick.size, tick.is_buyer_maker)
        return None


# ═══════════════════════════════════════════════════════════════════════════════
# 9.  Broadcast / WebSocket Layer
# ═══════════════════════════════════════════════════════════════════════════════

class BroadcastManager:
    def __init__(self):
        self._clients: List[WebSocket] = []
        self._lock = asyncio.Lock()
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._last_broadcast: float = 0.0

    def set_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop

    async def register(self, ws: WebSocket) -> None:
        async with self._lock:
            self._clients.append(ws)

    async def unregister(self, ws: WebSocket) -> None:
        async with self._lock:
            self._clients = [c for c in self._clients if c is not ws]

    async def _send_all(self, payload: dict) -> None:
        dead: List[WebSocket] = []
        async with self._lock:
            clients = list(self._clients)
        for ws in clients:
            try:
                await ws.send_json(payload)
            except Exception:
                dead.append(ws)
        for ws in dead:
            await self.unregister(ws)

    def push(self, payload: dict) -> None:
        """Throttled thread-safe broadcast."""
        now = time.monotonic()
        if now - self._last_broadcast < 1.0 / BROADCAST_HZ:
            return
        self._last_broadcast = now
        if self._loop:
            asyncio.run_coroutine_threadsafe(self._send_all(payload), self._loop)

    def push_immediate(self, payload: dict) -> None:
        """Bypass throttle – candle-close and signal events."""
        if self._loop:
            asyncio.run_coroutine_threadsafe(self._send_all(payload), self._loop)


# ═══════════════════════════════════════════════════════════════════════════════
# 10.  Replay Engine
# ═══════════════════════════════════════════════════════════════════════════════

class ReplayEngine:
    """Feeds historical TradeTick objects through the live pipeline."""

    def __init__(self, pipeline: "MarketPipeline"):
        self._pipeline = pipeline

    def replay(self, ticks: List[TradeTick], speed: float = 1.0) -> None:
        """speed=1.0 → real-time replay, speed=0 → maximum speed."""
        if not ticks:
            return
        t0_real = time.monotonic()
        t0_data = ticks[0].timestamp
        for tick in ticks:
            if speed > 0:
                target = t0_real + (tick.timestamp - t0_data) / speed
                delay = target - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
            self._pipeline.handle_tick(tick)


# ═══════════════════════════════════════════════════════════════════════════════
# Master Pipeline
# ═══════════════════════════════════════════════════════════════════════════════

class MarketPipeline:
    """Wires every engine together into a single unified processing graph."""

    def __init__(self, broadcast: BroadcastManager):
        # ── v1 engines ──────────────────────────────────────────────────────────
        self.data_engine    = DataEngine()
        self.order_book     = OrderBook()
        self.candle_manager = CandleManager()
        self.micro          = MicrostructureEngine()
        self.volume_profile = VolumeProfileEngine()
        self.dom_analytics  = DOMAnalyticsEngine(self.order_book)

        # ── v2 engines ──────────────────────────────────────────────────────────
        self.liquidity_flow  = LiquidityFlowTracker(self.order_book)
        self.ob_pressure     = OrderBookPressureModel(self.order_book)
        self.vacuum_detector = LiquidityVacuumDetector(self.order_book)
        self.delta_momentum  = DeltaMomentumEngine()
        self.poc_tracker     = ClusterPOCTracker()
        self.feature_engine  = FeatureVectorEngine()

        self.broadcast = broadcast

    # ── Live feed entry point ──────────────────────────────────────────────────

    def handle_raw_message(self, raw_json: str) -> None:
        try:
            data = json.loads(raw_json)
        except json.JSONDecodeError:
            return
            
        # Check stream type for combined streams
        stream = data.get("stream", "")
        if "trade" in stream:
            tick = self.data_engine.ingest_trade(data)
            if tick:
                self.handle_tick(tick)
        elif "depth" in stream:
            self.handle_order_book_message(data)
        else:
            # Fallback for direct streams
            tick = self.data_engine.ingest_trade(data)
            if tick:
                self.handle_tick(tick)

    # ── Hot path – called on every trade event ─────────────────────────────────

    def handle_tick(self, tick: TradeTick) -> None:
        cm = self.candle_manager

        # Broadcast trade immediately for tick-by-tick CVD / TPS
        self.broadcast.push_immediate({
            "type": "trade",
            "price": tick.price,
            "size": tick.size,
            "is_buyer_maker": tick.is_buyer_maker,
            "ts": tick.timestamp
        })

        # Bootstrap candle on first tick
        if cm.current is None:
            cm.process_tick(tick)

        # Always-on per-tick updates
        self.volume_profile.update(tick.price, tick.size)
        self.dom_analytics.update_avg(tick.size)
        self.feature_engine.record_price(tick.price, tick.timestamp)

        # Candle rotation
        closed = cm.process_tick(tick)
        if closed:
            self.delta_momentum.record_closed_candle(closed)
            poc_result = self.poc_tracker.record(closed)

            payload = closed.to_wire("close")
            payload["volume_profile"] = self.volume_profile.snapshot()
            payload["poc_tracker"]    = poc_result
            payload["delta_momentum"] = self.delta_momentum.compute()
            self.broadcast.push_immediate(payload)

        if cm.current is None:
            return

        # ── Derived analytics (every tick) ────────────────────────────────────
        micro_signals   = self.micro.analyse(tick, cm.current)
        dom_result      = self.dom_analytics.analyse()
        flow_result     = self.liquidity_flow.update()
        pressure_result = self.ob_pressure.compute()
        vacuum_result   = self.vacuum_detector.detect()
        dm_result       = self.delta_momentum.compute()
        poc_live        = {"poc_shift": "LIVE", "poc": cm.current.poc()}

        # Build feature vector
        fv = self.feature_engine.build(
            candle=cm.current,
            dom_result=dom_result,
            liquidity_flow_result=flow_result,
            pressure_result=pressure_result,
            vacuum_result=vacuum_result,
            delta_momentum_result=dm_result,
            poc_result=poc_live,
            spread=self.order_book.spread(),
        )

        # Immediate broadcast for actionable signals
        if micro_signals:
            self.broadcast.push_immediate({
                "type": "signals",
                "signals": micro_signals,
                "price": tick.price,
                "ts": tick.timestamp,
            })

        # Throttled comprehensive state update
        self.broadcast.push({
            "type": "update",
            # ── candle OHLCV + footprint ──
            **cm.current.to_wire("update"),
            # ── v1 analytics ──
            "dom": dom_result,
            # ── v2 analytics ──
            "liquidity_flow":  flow_result,
            "order_pressure":  pressure_result,
            "vacuum":          vacuum_result,
            "delta_momentum":  dm_result,
            "feature_vector":  fv.to_dict(),
        })

    def handle_order_book_message(self, raw: dict) -> None:
        levels = self.data_engine.ingest_order_book(raw)
        for level in levels:
            self.order_book.apply(level)


# ═══════════════════════════════════════════════════════════════════════════════
# FastAPI application
# ═══════════════════════════════════════════════════════════════════════════════

broadcast_mgr = BroadcastManager()
pipeline      = MarketPipeline(broadcast_mgr)
replay_engine = ReplayEngine(pipeline)

app = FastAPI(title="Professional Market Data Engine v2")


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    await broadcast_mgr.register(ws)
    try:
        while True:
            await ws.receive_text()
    except (WebSocketDisconnect, Exception):
        await broadcast_mgr.unregister(ws)


# ── REST endpoints ─────────────────────────────────────────────────────────────

@app.get("/order_book")
async def get_order_book(symbol: str = "btcusdt", depth: int = 100):
    # Consolidated order book endpoint
    bids = sorted(pipeline.order_book.bids.items(), key=lambda x: x[0], reverse=True)[:depth]
    asks = sorted(pipeline.order_book.asks.items(), key=lambda x: x[0])[:depth]
    return {
        "lastUpdateId": pipeline.order_book.last_update_id,
        "bids": [[str(p), str(s)] for p, s in bids],
        "asks": [[str(p), str(s)] for p, s in asks]
    }

@app.get("/candles")
async def get_candles(limit: int = 50):
    closed = list(pipeline.candle_manager.closed)[-limit:]
    return [c.to_wire("historical") for c in closed]

@app.get("/volume_profile")
async def get_volume_profile():
    return pipeline.volume_profile.snapshot()

@app.get("/dom")
async def get_dom():
    return pipeline.dom_analytics.analyse()


@app.get("/liquidity_flow")
async def get_liquidity_flow():
    result = pipeline.liquidity_flow.update()
    result["net_flow_10"] = pipeline.liquidity_flow.recent_net_flow(10)
    return result


@app.get("/order_pressure")
async def get_order_pressure():
    return pipeline.ob_pressure.compute()


@app.get("/vacuum")
async def get_vacuum():
    return pipeline.vacuum_detector.detect()


@app.get("/delta_momentum")
async def get_delta_momentum():
    return pipeline.delta_momentum.compute()


@app.get("/poc_history")
async def get_poc_history(n: int = 20):
    return pipeline.poc_tracker.history(n)


@app.get("/feature_vectors")
async def get_feature_vectors(n: int = 20):
    return pipeline.feature_engine.recent_vectors(n)


# ── Startup ────────────────────────────────────────────────────────────────────

@app.on_event("startup")
async def startup_event():
    broadcast_mgr.set_loop(asyncio.get_running_loop())
    threading.Thread(target=_run_binance_feed, daemon=True).start()


# ═══════════════════════════════════════════════════════════════════════════════
# Exchange feed thread
# ═══════════════════════════════════════════════════════════════════════════════

def _run_binance_feed():
    def on_message(ws_app, message):
        pipeline.handle_raw_message(message)

    def on_error(ws_app, error):
        print(f"[Feed] Error: {error}")

    def on_open(ws_app):
        print("[Feed] Connected to Binance")

    def on_close(ws_app, *args):
        print("[Feed] Disconnected – reconnecting in 5 s …")
        time.sleep(5)
        _run_binance_feed()

    ws = websocket.WebSocketApp(
        BINANCE_WS_URL,
        on_message=on_message,
        on_error=on_error,
        on_open=on_open,
        on_close=on_close,
    )
    ws.run_forever(ping_interval=20, ping_timeout=10)


# ═══════════════════════════════════════════════════════════════════════════════
# Entry point
# ═══════════════════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="info")