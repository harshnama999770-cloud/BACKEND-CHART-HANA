const store = {
    candles: {}
};

function getCandles(symbol, tf){
    if(!store.candles[symbol]) return [];
    return store.candles[symbol][tf] || [];
}

function addCandle(symbol, tf, candle){
    if(!store.candles[symbol]) store.candles[symbol] = {};
    if(!store.candles[symbol][tf]) store.candles[symbol][tf] = [];
    store.candles[symbol][tf].push(candle);
}

function trim(symbol, tf, max){
    if(store.candles[symbol] && store.candles[symbol][tf] && store.candles[symbol][tf].length > max){
        store.candles[symbol][tf].shift();
    }
}

module.exports = {
    store,
    getCandles,
    addCandle,
    trim
};