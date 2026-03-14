const WebSocket = require("ws");
const {processTrade} = require("./candleengine");
const {candleEvents} = require("./events");

function startStream(){

    const symbols = ["btcusdt", "ethusdt", "solusdt", "bnbusdt", "xrpusdt"];
    const streams = symbols.map(s => `${s}@aggTrade/${s}@depth@100ms`).join("/");
    
    const ws = new WebSocket(
        `wss://stream.binance.com:9443/stream?streams=${streams}`
    );

    ws.on("message",(data)=>{

        const msg = JSON.parse(data);
        const stream = msg.stream;
        const payload = msg.data;

        const symbol = symbols.find(s => stream.startsWith(s));
        if(!symbol) return;

        if (stream.includes("aggTrade")) {
            const price = parseFloat(payload.p);
            const qty = parseFloat(payload.q);
            const time = payload.T;
            const isBuyerMaker = payload.m;

            processTrade(symbol, price, qty, time, isBuyerMaker);
            candleEvents.emit("trade", {symbol, price, qty, time, isBuyerMaker});
        } else if (stream.includes("depth")) {
            candleEvents.emit("depthUpdate", {symbol, data: payload});
        }

    });

    ws.on("error", (e) => console.error("Binance WS Error", e));
    ws.on("close", () => {
        console.log("Binance WS Closed, reconnecting...");
        setTimeout(startStream, 5000);
    });

}

module.exports = {
    startStream
};