SELECT id, asset_type, asset_code, order_no, quantity, order_price, filled_qty
FROM s_trading_signal
WHERE signal_reason = %s
  AND status IN (%s, %s, %s)
ORDER BY id DESC
LIMIT 1
