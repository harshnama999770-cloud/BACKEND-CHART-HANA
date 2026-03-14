import asyncio
import json
import logging
import threading
import time
from collections import deque
from typing import Dict, List, Optional

import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Query
from fastapi.middleware.cors import CORSMiddleware
import websocket

# ── CONFIGURATION ─────────────────────────────────────────────────────────────

# Initial symbol
DEFAULT_SYMBOL = "btcusdt"

# Logging setup
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

# ── DATA MODELS ───────────────────────────────────────────────────────────────

class MarketState:
    def __init__(self, symbol: str):
        self.symbol = symbol
        self.candles = deque(maxlen=1000)
        self.order_book = {"bids": {}, "asks": {}, "lastUpdateId": 0}
        self.current_candle = None
        self.last_price = 0.0
        self.lock = threading.Lock()
        self.interval_seconds = 60 # Default 1m

    def update_order_book(self, data: dict):
        with self.lock:
            self.order_book["lastUpdateId"] = data.get("u", 0)
            # Binance depth stream uses 'b' for bids and 'a' for asks
            for p, q in data.get("b", []):
                price = float(p)
                qty = float(q)
                if qty == 0:
                    self.order_book["bids"].pop(price, None)
                else:
                    self.order_book["bids"][price] = qty
            
            for p, q in data.get("a", []):
                price = float(p)
                qty = float(q)
                if qty == 0:
                    self.order_book["asks"].pop(price, None)
                else:
                    self.order_book["asks"][price] = qty

    def process_trade(self, price: float, qty: float, is_buyer_maker: bool, ts: int, interval: int = 60):
        with self.lock:
            self.last_price = price
            self.interval_seconds = interval
            slot_start = (ts // (interval * 1000)) * (interval * 1000)

            if not self.current_candle or self.current_candle["time"] != slot_start:
                if self.current_candle:
                    self.candles.append(self.current_candle)
                
                self.current_candle = {
                    "time": slot_start,
                    "open": price,
                    "high": price,
                    "low": price,
                    "close": price,
                    "volume": qty,
                    "footprint": {}
                }
            else:
                c = self.current_candle
                c["high"] = max(c["high"], price)
                c["low"] = min(c["low"], price)
                c["close"] = price
                c["volume"] += qty

            # Update Footprint (rounded to 2 decimal places for BTC, etc)
            p_str = f"{price:.2f}"
            fp = self.current_candle["footprint"]
            if p_str not in fp:
                fp[p_str] = {"bid": 0.0, "ask": 0.0}
            
            if is_buyer_maker:
                fp[p_str]["bid"] += qty
            else:
                fp[p_str]["ask"] += qty

# ── BROADCAST MANAGER ─────────────────────────────────────────────────────────

class BroadcastManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)

    async def broadcast(self, message: dict):
        for connection in self.active_connections:
            try:
                await connection.send_json(message)
            except Exception:
                pass

# ── API APPLICATION ───────────────────────────────────────────────────────────

app = FastAPI(title="Hana Chart Cloud Backend")
broadcaster = BroadcastManager()

# Dictionary to hold states for different symbols
market_states: Dict[str, MarketState] = {}

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

def get_market_state(symbol: str) -> MarketState:
    symbol = symbol.lower()
    if symbol not in market_states:
        market_states[symbol] = MarketState(symbol)
        # Start a new feed for this symbol if not already running
        threading.Thread(target=run_binance_feed, args=(symbol,), daemon=True).start()
    return market_states[symbol]

@app.get("/candles")
async def get_candles(symbol: str = "btcusdt", tf: str = "1m", limit: int = 100):
    # tf mapping
    tf_map = {"30s": 30, "1m": 60, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600}
    interval = tf_map.get(tf, 60)
    
    market = get_market_state(symbol)
    with market.lock:
        history = list(market.candles)
        if market.current_candle:
            history.append(market.current_candle)
        return history[-limit:]

@app.get("/depth")
async def get_depth(symbol: str = "btcusdt"):
    market = get_market_state(symbol)
    with market.lock:
        bids = sorted(market.order_book["bids"].items(), key=lambda x: x[0], reverse=True)[:50]
        asks = sorted(market.order_book["asks"].items(), key=lambda x: x[0])[:50]
        return {
            "lastUpdateId": market.order_book["lastUpdateId"],
            "bids": [[str(p), str(q)] for p, q in bids],
            "asks": [[str(p), str(q)] for p, q in asks]
        }

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await broadcaster.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except (WebSocketDisconnect, Exception):
        broadcaster.disconnect(websocket)

# ── BINANCE FEED ──────────────────────────────────────────────────────────────

active_feeds = set()

def run_binance_feed(symbol: str):
    if symbol in active_feeds:
        return
    active_feeds.add(symbol)
    
    ws_url = f"wss://stream.binance.com:9443/stream?streams={symbol}@trade/{symbol}@depth20"
    market = get_market_state(symbol)

    def on_message(ws, message):
        try:
            msg = json.loads(message)
            stream = msg.get("stream", "")
            data = msg.get("data", {})

            if "trade" in stream:
                price = float(data["p"])
                qty = float(data["q"])
                is_buyer_maker = data["m"]
                ts = data["T"]
                
                # Get current interval from state
                interval = market.interval_seconds
                market.process_trade(price, qty, is_buyer_maker, ts, interval)
                
                # Broadcast
                payload = {
                    "type": "trade",
                    "symbol": symbol,
                    "data": {"p": data["p"], "q": data["q"], "m": data["m"], "T": data["T"]}
                }
                asyncio.run(broadcaster.broadcast(payload))
            
            elif "depth" in stream:
                market.update_order_book(data)
                payload = {
                    "type": "depth",
                    "symbol": symbol,
                    "data": {"b": data.get("b", []), "a": data.get("a", []), "u": data.get("u", 0)}
                }
                asyncio.run(broadcaster.broadcast(payload))

        except Exception as e:
            pass

    def on_error(ws, error):
        logger.error(f"WS Error for {symbol}: {error}")

    def on_close(ws, status, msg):
        logger.warning(f"WS Closed for {symbol}. Reconnecting...")
        active_feeds.remove(symbol)
        time.sleep(5)
        run_binance_feed(symbol)

    ws = websocket.WebSocketApp(
        ws_url,
        on_message=on_message,
        on_error=on_error,
        on_close=on_close
    )
    ws.run_forever()

if __name__ == "__main__":
    # Pre-start default symbol
    get_market_state(DEFAULT_SYMBOL)
    uvicorn.run(app, host="0.0.0.0", port=8000)
