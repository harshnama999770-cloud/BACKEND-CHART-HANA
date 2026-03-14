"""
Professional Order Flow Analysis
=================================
Absorption Bar + Dominant Bar Detection + Trade Setup Recognition
Based on institutional order flow methodology
"""

from dataclasses import dataclass, field
from typing import Optional
from collections import deque
import statistics


# ─────────────────────────────────────────────
# DATA STRUCTURES
# ─────────────────────────────────────────────

@dataclass
class Candle:
    """Represents a single OHLCV candle with order-flow data."""
    timestamp: str
    open: float
    high: float
    low: float
    close: float
    volume: float
    ask_volume: float
    bid_volume: float

    @property
    def delta(self) -> float:
        return self.ask_volume - self.bid_volume

    @property
    def candle_range(self) -> float:
        return self.high - self.low

    @property
    def upper_wick(self) -> float:
        return self.high - max(self.open, self.close)

    @property
    def lower_wick(self) -> float:
        return min(self.open, self.close) - self.low

    @property
    def close_position(self) -> float:
        """Close location as % of candle range (0 = at low, 1 = at high)."""
        return (self.close - self.low) / self.candle_range if self.candle_range > 0 else 0.5

    @property
    def bid_ask_imbalance(self) -> float:
        """Imbalance ratio: positive = ask dominant, negative = bid dominant."""
        if self.volume == 0:
            return 0.0
        return (self.ask_volume - self.bid_volume) / self.volume


@dataclass
class TradeSignal:
    """Output signal from detection logic."""
    signal_type: str          # e.g. BULLISH_ABSORPTION, BEARISH_DOM_BAR
    direction: str            # LONG or SHORT
    timestamp: str
    candle: Candle
    confidence: float         # 0.0 – 1.0
    notes: list = field(default_factory=list)

    def __str__(self):
        return (
            f"[{self.timestamp}] {self.signal_type} | {self.direction} | "
            f"Confidence: {self.confidence:.0%} | Notes: {'; '.join(self.notes)}"
        )


# ─────────────────────────────────────────────
# ROLLING STATS (No external dependencies)
# ─────────────────────────────────────────────

class RollingStats:
    """Maintains a rolling window for computing average volume and delta."""

    def __init__(self, window: int = 20):
        self.window = window
        self._volumes: deque = deque(maxlen=window)
        self._deltas: deque = deque(maxlen=window)

    def update(self, candle: Candle):
        self._volumes.append(candle.volume)
        self._deltas.append(abs(candle.delta))

    @property
    def avg_volume(self) -> float:
        return statistics.mean(self._volumes) if self._volumes else 1.0

    @property
    def avg_delta(self) -> float:
        return statistics.mean(self._deltas) if self._deltas else 1.0

    @property
    def ready(self) -> bool:
        return len(self._volumes) >= self.window


# ─────────────────────────────────────────────
# THRESHOLDS CONFIG
# ─────────────────────────────────────────────

@dataclass
class Thresholds:
    """Professional order-flow detection thresholds."""
    # Absorption
    absorption_volume_multiplier: float = 1.5   # volume > N × avg
    absorption_delta_multiplier: float = 2.0    # |delta| > N × avg_delta
    absorption_wick_ratio: float = 0.30          # wick > 30% of range

    # DOM Bar
    dom_volume_multiplier: float = 2.0
    dom_delta_multiplier: float = 3.0
    dom_close_high: float = 0.70                # close > 70% of range (bullish)
    dom_close_low: float = 0.30                 # close < 30% of range (bearish)

    # Confirmation
    imbalance_ratio: float = 0.60               # 60% one-sided
    stacked_imbalance_levels: int = 3


# ─────────────────────────────────────────────
# CORE DETECTION FUNCTIONS
# ─────────────────────────────────────────────

def detect_absorption_bar(
    candle: Candle,
    avg_volume: float,
    avg_delta: float,
    cfg: Thresholds = Thresholds()
) -> Optional[TradeSignal]:
    """
    Absorption Bar: aggressive orders hit a level but price refuses to move.
    Bullish  → large sell volume, negative delta, lower wick, close UP
    Bearish  → large buy volume, positive delta, upper wick, close DOWN
    """
    notes = []
    vol_ok = candle.volume > avg_volume * cfg.absorption_volume_multiplier
    if vol_ok:
        notes.append(f"Volume {candle.volume:.0f} > {avg_volume * cfg.absorption_volume_multiplier:.0f} threshold")

    # ── Bullish Absorption ──────────────────────────────────────────
    bull_delta = candle.delta < -(avg_delta * cfg.absorption_delta_multiplier)
    bull_wick  = candle.lower_wick > candle.candle_range * cfg.absorption_wick_ratio
    bull_close = candle.close > candle.open

    if vol_ok and bull_delta and bull_wick and bull_close:
        confidence = _absorption_confidence(candle, avg_volume, avg_delta, cfg, "bullish")
        notes += [
            f"Delta {candle.delta:.0f} (strongly negative = sell pressure)",
            f"Lower wick {candle.lower_wick:.4f} > {cfg.absorption_wick_ratio:.0%} of range",
            "Closed above open → buyers absorbed sells"
        ]
        return TradeSignal("BULLISH_ABSORPTION", "LONG", candle.timestamp, candle, confidence, notes)

    # ── Bearish Absorption ──────────────────────────────────────────
    bear_delta = candle.delta > (avg_delta * cfg.absorption_delta_multiplier)
    bear_wick  = candle.upper_wick > candle.candle_range * cfg.absorption_wick_ratio
    bear_close = candle.close < candle.open

    if vol_ok and bear_delta and bear_wick and bear_close:
        confidence = _absorption_confidence(candle, avg_volume, avg_delta, cfg, "bearish")
        notes += [
            f"Delta {candle.delta:.0f} (strongly positive = buy pressure)",
            f"Upper wick {candle.upper_wick:.4f} > {cfg.absorption_wick_ratio:.0%} of range",
            "Closed below open → sellers absorbed buys"
        ]
        return TradeSignal("BEARISH_ABSORPTION", "SHORT", candle.timestamp, candle, confidence, notes)

    return None


def detect_dom_bar(
    candle: Candle,
    avg_volume: float,
    avg_delta: float,
    cfg: Thresholds = Thresholds()
) -> Optional[TradeSignal]:
    """
    Dominant Bar: one side aggressively controls the entire auction.
    Bullish  → high delta, volume expansion, close near high
    Bearish  → low delta, volume expansion, close near low
    """
    notes = []
    vol_ok = candle.volume > avg_volume * cfg.dom_volume_multiplier
    if vol_ok:
        notes.append(f"Volume {candle.volume:.0f} > {avg_volume * cfg.dom_volume_multiplier:.0f} threshold")

    # ── Bullish DOM Bar ─────────────────────────────────────────────
    if (
        vol_ok
        and candle.delta > avg_delta * cfg.dom_delta_multiplier
        and candle.close_position > cfg.dom_close_high
    ):
        confidence = _dom_confidence(candle, avg_volume, avg_delta, cfg, "bullish")
        notes += [
            f"Delta {candle.delta:.0f} > {avg_delta * cfg.dom_delta_multiplier:.0f} (buyers dominating)",
            f"Close position {candle.close_position:.0%} of range (near high)",
        ]
        return TradeSignal("BULLISH_DOM_BAR", "LONG", candle.timestamp, candle, confidence, notes)

    # ── Bearish DOM Bar ─────────────────────────────────────────────
    if (
        vol_ok
        and candle.delta < -(avg_delta * cfg.dom_delta_multiplier)
        and candle.close_position < cfg.dom_close_low
    ):
        confidence = _dom_confidence(candle, avg_volume, avg_delta, cfg, "bearish")
        notes += [
            f"Delta {candle.delta:.0f} < -{avg_delta * cfg.dom_delta_multiplier:.0f} (sellers dominating)",
            f"Close position {candle.close_position:.0%} of range (near low)",
        ]
        return TradeSignal("BEARISH_DOM_BAR", "SHORT", candle.timestamp, candle, confidence, notes)

    return None


# ─────────────────────────────────────────────
# CONFIRMATION CHECKS
# ─────────────────────────────────────────────

def check_imbalance(candle: Candle, cfg: Thresholds = Thresholds()) -> Optional[str]:
    """3:1 bid/ask imbalance check."""
    imb = candle.bid_ask_imbalance
    if imb > cfg.imbalance_ratio:
        return f"ASK_DOMINANT (imbalance {imb:.0%})"
    if imb < -cfg.imbalance_ratio:
        return f"BID_DOMINANT (imbalance {abs(imb):.0%})"
    return None


def check_stacked_imbalance(candles: list[Candle], cfg: Thresholds = Thresholds()) -> Optional[str]:
    """3+ consecutive candles with same-side imbalance = stacked imbalance."""
    if len(candles) < cfg.stacked_imbalance_levels:
        return None

    recent = candles[-cfg.stacked_imbalance_levels:]
    imbalances = [c.bid_ask_imbalance for c in recent]

    if all(i > cfg.imbalance_ratio for i in imbalances):
        return f"STACKED_ASK_IMBALANCE ({cfg.stacked_imbalance_levels} levels)"
    if all(i < -cfg.imbalance_ratio for i in imbalances):
        return f"STACKED_BID_IMBALANCE ({cfg.stacked_imbalance_levels} levels)"
    return None


def check_iceberg(candles: list[Candle], price_tolerance: float = 0.5) -> Optional[str]:
    """
    Iceberg detection: repeated absorption at the same price level.
    Looks for 2+ absorption signals near the same price.
    """
    if len(candles) < 2:
        return None

    lows = [c.low for c in candles[-5:]]
    highs = [c.high for c in candles[-5:]]

    # Cluster lows (support iceberg)
    if max(lows) - min(lows) <= price_tolerance:
        return f"ICEBERG_SUPPORT at ~{statistics.mean(lows):.2f}"
    # Cluster highs (resistance iceberg)
    if max(highs) - min(highs) <= price_tolerance:
        return f"ICEBERG_RESISTANCE at ~{statistics.mean(highs):.2f}"
    return None


# ─────────────────────────────────────────────
# FULL SETUP DETECTOR
# ─────────────────────────────────────────────

class OrderFlowSetupDetector:
    """
    Detects complete institutional trade setups:

    Bullish: Liquidity Sweep ↓ → Bearish DOM Bar → Bullish Absorption → Long Entry
    Bearish: Liquidity Sweep ↑ → Bullish DOM Bar → Bearish Absorption → Short Entry
    """

    def __init__(self, window: int = 20, cfg: Thresholds = Thresholds()):
        self.stats = RollingStats(window)
        self.cfg = cfg
        self.candle_history: list[Candle] = []
        self.signal_history: list[TradeSignal] = []

    def process(self, candle: Candle) -> dict:
        """
        Process one candle and return all detected signals + confirmations.

        Returns a result dict with:
          - absorption: TradeSignal or None
          - dom_bar: TradeSignal or None
          - imbalance: str or None
          - stacked_imbalance: str or None
          - iceberg: str or None
          - setup: str or None  (full institutional setup name)
        """
        self.stats.update(candle)
        self.candle_history.append(candle)

        result = {
            "absorption": None,
            "dom_bar": None,
            "imbalance": None,
            "stacked_imbalance": None,
            "iceberg": None,
            "setup": None,
        }

        if not self.stats.ready:
            return result  # Warming up rolling window

        avg_vol   = self.stats.avg_volume
        avg_delta = self.stats.avg_delta

        result["absorption"]         = detect_absorption_bar(candle, avg_vol, avg_delta, self.cfg)
        result["dom_bar"]            = detect_dom_bar(candle, avg_vol, avg_delta, self.cfg)
        result["imbalance"]          = check_imbalance(candle, self.cfg)
        result["stacked_imbalance"]  = check_stacked_imbalance(self.candle_history, self.cfg)
        result["iceberg"]            = check_iceberg(self.candle_history)

        # Track signals for setup logic
        if result["absorption"]:
            self.signal_history.append(result["absorption"])
        if result["dom_bar"]:
            self.signal_history.append(result["dom_bar"])

        result["setup"] = self._detect_full_setup()
        return result

    def _detect_full_setup(self) -> Optional[str]:
        """
        Looks at recent signals for a full professional setup sequence.

        Bullish: BEARISH_DOM_BAR → BULLISH_ABSORPTION  (liquidity sweep implied)
        Bearish: BULLISH_DOM_BAR → BEARISH_ABSORPTION
        """
        recent = [s.signal_type for s in self.signal_history[-5:]]

        if "BEARISH_DOM_BAR" in recent and "BULLISH_ABSORPTION" in recent:
            bearish_idx = max(i for i, s in enumerate(recent) if s == "BEARISH_DOM_BAR")
            bullish_idx = max(i for i, s in enumerate(recent) if s == "BULLISH_ABSORPTION")
            if bullish_idx > bearish_idx:
                return "⬆ BULLISH INSTITUTIONAL SETUP: Sweep → DOM → Absorption → LONG"

        if "BULLISH_DOM_BAR" in recent and "BEARISH_ABSORPTION" in recent:
            bullish_idx = max(i for i, s in enumerate(recent) if s == "BULLISH_DOM_BAR")
            bearish_idx = max(i for i, s in enumerate(recent) if s == "BEARISH_ABSORPTION")
            if bearish_idx > bullish_idx:
                return "⬇ BEARISH INSTITUTIONAL SETUP: Sweep → DOM → Absorption → SHORT"

        return None


# ─────────────────────────────────────────────
# CONFIDENCE SCORING (internal helpers)
# ─────────────────────────────────────────────

def _absorption_confidence(candle, avg_volume, avg_delta, cfg, direction) -> float:
    score = 0.0
    score += min(candle.volume / (avg_volume * cfg.absorption_volume_multiplier), 2.0) * 0.3
    if direction == "bullish":
        score += min(abs(candle.delta) / (avg_delta * cfg.absorption_delta_multiplier), 2.0) * 0.35
        score += min(candle.lower_wick / (candle.candle_range * cfg.absorption_wick_ratio), 2.0) * 0.35
    else:
        score += min(abs(candle.delta) / (avg_delta * cfg.absorption_delta_multiplier), 2.0) * 0.35
        score += min(candle.upper_wick / (candle.candle_range * cfg.absorption_wick_ratio), 2.0) * 0.35
    return round(min(score / 2.0, 1.0), 2)


def _dom_confidence(candle, avg_volume, avg_delta, cfg, direction) -> float:
    score = 0.0
    score += min(candle.volume / (avg_volume * cfg.dom_volume_multiplier), 2.0) * 0.33
    score += min(abs(candle.delta) / (avg_delta * cfg.dom_delta_multiplier), 2.0) * 0.33
    if direction == "bullish":
        score += min(candle.close_position / cfg.dom_close_high, 2.0) * 0.34
    else:
        score += min((1 - candle.close_position) / (1 - cfg.dom_close_low), 2.0) * 0.34
    return round(min(score / 2.0, 1.0), 2)


# ─────────────────────────────────────────────
# PRETTY PRINTER
# ─────────────────────────────────────────────

def print_result(candle: Candle, result: dict):
    header = f"\n{'═'*60}\n  Candle @ {candle.timestamp}\n{'═'*60}"
    print(header)
    print(f"  O:{candle.open} H:{candle.high} L:{candle.low} C:{candle.close}")
    print(f"  Volume:{candle.volume:.0f}  Delta:{candle.delta:+.0f}  "
          f"Ask:{candle.ask_volume:.0f}  Bid:{candle.bid_volume:.0f}")

    if result["dom_bar"]:
        s = result["dom_bar"]
        print(f"\n  🔶 {s.signal_type} (confidence {s.confidence:.0%})")
        for n in s.notes:
            print(f"     • {n}")

    if result["absorption"]:
        s = result["absorption"]
        print(f"\n  🔷 {s.signal_type} (confidence {s.confidence:.0%})")
        for n in s.notes:
            print(f"     • {n}")

    if result["imbalance"]:
        print(f"\n  ⚖  Imbalance: {result['imbalance']}")
    if result["stacked_imbalance"]:
        print(f"  📚 Stacked:   {result['stacked_imbalance']}")
    if result["iceberg"]:
        print(f"  🧊 Iceberg:   {result['iceberg']}")

    if result["setup"]:
        print(f"\n  ✅ FULL SETUP → {result['setup']}")

    if not any(result.values()):
        print("  — No signal —")


# ─────────────────────────────────────────────
# DEMO / TEST
# ─────────────────────────────────────────────

if __name__ == "__main__":
    print("Order Flow Analysis Engine — Demo Run")
    print("=" * 60)

    # Simulate 25 candles worth of data (warm-up = 20, then signals)
    import random
    random.seed(42)

    detector = OrderFlowSetupDetector(window=20)

    # Generate 20 warm-up candles (neutral, average activity)
    warmup = []
    price = 4500.0
    for i in range(20):
        close = price + random.uniform(-5, 5)
        ask   = random.uniform(400, 600)
        bid   = random.uniform(400, 600)
        c = Candle(
            timestamp=f"2024-01-01 09:{i:02d}:00",
            open=price, high=price + 8, low=price - 8, close=close,
            volume=ask + bid, ask_volume=ask, bid_volume=bid
        )
        warmup.append(c)
        detector.process(c)
        price = close

    print(f"[Warmed up with {len(warmup)} candles. Avg volume ~ {detector.stats.avg_volume:.0f}]\n")

    # ── Scenario 1: Bearish DOM Bar (liquidity sweep up) ──────────────
    s1 = Candle(
        timestamp="2024-01-01 09:21:00",
        open=price, high=price + 30, low=price - 5,
        close=price - 20,                         # closes near low
        volume=2800, ask_volume=1900, bid_volume=900
    )
    r1 = detector.process(s1)
    print_result(s1, r1)
    price = s1.close

    # ── Scenario 2: Bearish Absorption (sell absorbed, reversal) ──────
    s2 = Candle(
        timestamp="2024-01-01 09:22:00",
        open=price, high=price + 25, low=price - 6,
        close=price - 10,                         # upper wick, closes lower
        volume=1400, ask_volume=950, bid_volume=450
    )
    r2 = detector.process(s2)
    print_result(s2, r2)
    price = s2.close

    # ── Scenario 3: Bullish Absorption (classic reversal bar) ──────────
    s3 = Candle(
        timestamp="2024-01-01 09:23:00",
        open=price, high=price + 8, low=price - 22,
        close=price + 5,                           # large lower wick, closes up
        volume=1600, ask_volume=300, bid_volume=1300
    )
    r3 = detector.process(s3)
    print_result(s3, r3)
    price = s3.close

    # ── Scenario 4: Bullish DOM Bar ────────────────────────────────────
    s4 = Candle(
        timestamp="2024-01-01 09:24:00",
        open=price, high=price + 35, low=price - 3,
        close=price + 30,                          # closes near high
        volume=3000, ask_volume=2400, bid_volume=600
    )
    r4 = detector.process(s4)
    print_result(s4, r4)

    print("\n" + "═" * 60)
    print("  Run complete. Plug in live candle data via process() loop.")
    print("═" * 60)