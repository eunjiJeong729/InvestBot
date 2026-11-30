UPDATE s_trading_signal
SET status = %s,
    order_no = %s,
    submitted_at = %s,
    updated_at = %s
WHERE id = %s
