SELECT asset_code,
       SUM(CASE WHEN signal_type = 'BUY' THEN filled_qty ELSE -filled_qty END) AS net_qty
FROM s_trading_signal
GROUP BY asset_code
HAVING net_qty > 0
