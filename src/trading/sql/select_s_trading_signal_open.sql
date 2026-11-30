SELECT id, order_no, quantity, filled_qty, filled_price, filled_at, status, submitted_at
FROM s_trading_signal
WHERE status IN (%s, %s, %s)
  AND order_no IS NOT NULL
