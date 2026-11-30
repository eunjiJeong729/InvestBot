SELECT id, order_no, quantity, filled_qty, filled_price, filled_at, status
FROM s_trading_signal
WHERE status IN (%s, %s)
  AND order_no IS NOT NULL
  AND DATE(created_at) = %s
