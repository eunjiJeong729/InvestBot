SELECT id, asset_type, asset_code, quantity, filled_qty, status, order_no
FROM s_trading_signal
WHERE signal_reason = %s
  AND DATE(created_at) = %s
ORDER BY id DESC
LIMIT 1
