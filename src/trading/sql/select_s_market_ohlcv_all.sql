SELECT asset_type, asset_code, market_time, open_price, high_price, low_price, close_price, volume
FROM s_market_ohlcv
WHERE DATE(market_time) = %s
ORDER BY asset_type, asset_code, market_time
