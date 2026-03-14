const express = require("express");
const http = require("http");
const WebSocket = require("ws");
const path = require("path");
const {startStream} = require("./binancestream");
const candlesRoute = require("./candleroute");
const {candleEvents} = require("./events");

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

app.use(express.static(__dirname));

app.get("/", (req, res) => {
    res.sendFile(path.join(__dirname, "index.html"));
});

app.get("/chart", (req, res) => {
    res.sendFile(path.join(__dirname, "homepage.html"));
});

app.get("/prediction", (req, res) => {
    res.sendFile(path.join(__dirname, "prediction.html"));
});

app.use("/candles",candlesRoute);

app.get("/order_book", (req, res) => {
    res.json({ lastUpdateId: 0, bids: [], asks: [] });
});

wss.on("connection",(ws)=>{
    console.log("Client connected");
});

candleEvents.on("candleUpdate",(data)=>{
    const msg = JSON.stringify({type:"update",...data});
    wss.clients.forEach(client => {
        if(client.readyState === WebSocket.OPEN){
            client.send(msg);
        }
    });
});

candleEvents.on("depthUpdate",({symbol, data})=>{
    const msg = JSON.stringify({type:"depth", symbol, data});
    wss.clients.forEach(client => {
        if(client.readyState === WebSocket.OPEN){
            client.send(msg);
        }
    });
});

candleEvents.on("trade",(data)=>{
    const msg = JSON.stringify({type:"trade",...data});
    wss.clients.forEach(client => {
        if(client.readyState === WebSocket.OPEN){
            client.send(msg);
        }
    });
});

startStream();

server.listen(3000,()=>{
    console.log("Server running on http://localhost:3000");
});