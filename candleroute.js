const express = require("express");
const router = express.Router();
const {getCandles} = require("./memoryStore");

router.get("/",(req,res)=>{

    const symbol = req.query.symbol || "btcusdt";
    const tf = req.query.tf || "1m";

    res.json(getCandles(symbol, tf));

});

module.exports = router;
