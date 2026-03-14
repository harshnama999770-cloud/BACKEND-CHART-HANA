const {store,addCandle,trim} = require("./memoryStore");
const {alignTimestamp} = require("./timeUtils");
const {candleEvents} = require("./events");
const {norm, decimals} = require("./priceUtils");

const timeframes = ["30s","1m","5m","15m","30m","1h","2h"];

const TICK_SIZES = {
    btcusdt: 1.0,
    ethusdt: 0.10,
    solusdt: 0.01,
    bnbusdt: 0.10,
    xrpusdt: 0.0001,
};

function processTrade(symbol, price, qty, time, isBuyerMaker){

    const TICK = TICK_SIZES[symbol] || 0.01;
    const prec = decimals(TICK);

    for(const tf of timeframes){

        const candleTime = alignTimestamp(time,tf);
        
        if(!store.candles[symbol]) store.candles[symbol] = {};
        const arr = store.candles[symbol][tf] || [];
        let last = arr[arr.length - 1];

        const normalizedPrice = norm(price, TICK);
        const pStr = normalizedPrice.toFixed(prec);

        let currentCandle;

        if(!last || last.time !== candleTime){

            currentCandle = {
                time:candleTime,
                open:price,
                high:price,
                low:price,
                close:price,
                volume:qty,
                footprint:{}
            };

            currentCandle.footprint[pStr] = {bid:0,ask:0};
            if(isBuyerMaker) currentCandle.footprint[pStr].bid += qty;
            else              currentCandle.footprint[pStr].ask += qty;

            addCandle(symbol, tf, currentCandle);
            trim(symbol, tf, 1000); 

        }else{

            last.high = Math.max(last.high,price);
            last.low = Math.min(last.low,price);
            last.close = price;
            last.volume += qty;

            if(!last.footprint[pStr]) last.footprint[pStr] = {bid:0,ask:0};
            if(isBuyerMaker) last.footprint[pStr].bid += qty;
            else              last.footprint[pStr].ask += qty;
            
            currentCandle = last;
        }

        candleEvents.emit("candleUpdate",{symbol, tf, candle:currentCandle});
    }
}

module.exports = {
    processTrade
};


/*This file is the core trade → candle engine of your order-flow system.
It converts raw trades into multi-timeframe candles with footprint data.*/