SELECT id, order_no, quantity, order_price
FROM s_trading_signal
WHERE asset_code = %s
  AND signal_reason = %s
  AND status IN (%s, %s, %s)
ORDER BY id DESC
LIMIT 1
