SELECT id, asset_type, asset_code, order_no
FROM s_trading_signal
WHERE status IN (%s, %s, %s)
  AND signal_reason != %s
  AND order_no IS NOT NULL
