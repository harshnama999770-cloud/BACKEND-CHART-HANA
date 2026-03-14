function alignTimestamp(time,tf){

    const map = {
        "30s":30000,
        "1m":60000,
        "5m":300000,
        "15m":900000,
        "30m":1800000,
        "1h":3600000,
        "2h":7200000
    };

    const size = map[tf];

    if(!size) return time;

    return Math.floor(time / size) * size;

}

module.exports = {
    alignTimestamp
};